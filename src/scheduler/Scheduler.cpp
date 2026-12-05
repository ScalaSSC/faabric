#include <faabric/batch-scheduler/BatchScheduler.h>
#include <faabric/executor/ExecutorFactory.h>
#include <faabric/planner/PlannerClient.h>
#include <faabric/planner/planner.pb.h>
#include <faabric/proto/faabric.pb.h>
#include <faabric/redis/Redis.h>
#include <faabric/scheduler/FunctionCallClient.h>
#include <faabric/scheduler/Scheduler.h>
#include <faabric/snapshot/SnapshotClient.h>
#include <faabric/snapshot/SnapshotRegistry.h>
#include <faabric/state/State.h>
#include <faabric/transport/PointToPointBroker.h>
#include <faabric/util/ParallelRunner.h>
#include <faabric/util/batch.h>
#include <faabric/util/bytes.h>
#include <faabric/util/clock.h>
#include <faabric/util/config.h>
#include <faabric/util/environment.h>
#include <faabric/util/func.h>
#include <faabric/util/gids.h>
#include <faabric/util/locks.h>
#include <faabric/util/logging.h>
#include <faabric/util/snapshot.h>
#include <faabric/util/string_tools.h>
#include <faabric/util/testing.h>
#include <faabric/util/timing.h>

#include <algorithm>
#include <cmath>
#include <fstream>
#include <limits>
#include <sstream>
#include <unordered_set>
#include <utility>

using namespace faabric::util;
using namespace faabric::snapshot;

constexpr int DEFAULT_SLOT_NUM = 100;

const std::string WORKER_ENQUEUE_TIME_KEY = "worker_queue_time_key";
// When a request was queued on the worker it is on now: unlike the key above,
// reset on every worker it reaches, so the wait it measures is this one's.
const std::string FLUX_LOCAL_ENQUEUE_KEY = "flux_local_enqueue_key";
const std::string WORKER_ENQUEUE_SIZE_KEY = "worker_queue_size_key";

namespace {
// Whether `msg` has waited in a worker queue already and not run yet: the
// enqueue time is set when it first reaches a worker, and dropped when it is
// dispatched to run.
bool queuedOnWorker(const faabric::Message& msg)
{
    return msg.metricrecorder().contains(WORKER_ENQUEUE_TIME_KEY);
}
}

struct VmCpuData
{
    long long idleTime;
    long long totalTime;
};

static VmCpuData readVmCpuData()
{
    std::ifstream file("/proc/stat");
    std::string line;
    std::getline(file, line);

    long long user, nice, system, idle, iowait, irq, softirq, steal, guest,
      guest_nice;
    sscanf(line.c_str(),
           "cpu %lld %lld %lld %lld %lld %lld %lld %lld %lld %lld",
           &user,
           &nice,
           &system,
           &idle,
           &iowait,
           &irq,
           &softirq,
           &steal,
           &guest,
           &guest_nice);

    long long idleTime = idle + iowait;
    long long nonIdleTime = user + nice + system + irq + softirq + steal;
    long long totalTime = idleTime + nonIdleTime;

    return { idleTime, totalTime };
}

namespace faabric::scheduler {

// How long an event-driven loop sleeps at most without being woken. Only a
// safety net against a missed wake-up: work is picked up when it arrives, not
// on this timer.
static constexpr auto SAFETY_WAKE = std::chrono::milliseconds(100);

static faabric::batch_scheduler::HostMap convertHostMap(
  const std::map<std::string, std::string>& registeredHostsMap)
{
    faabric::batch_scheduler::HostMap hostMap;
    for (const auto& [ip, hostId] : registeredHostsMap) {
        hostMap[ip] = std::make_shared<faabric::batch_scheduler::HostState>(
          ip, DEFAULT_SLOT_NUM, 0);
    }
    return hostMap;
}

Scheduler& getScheduler()
{
    static Scheduler sch;
    return sch;
}

Scheduler::Scheduler()
  : thisHost(faabric::util::getSystemConfig().endpointHost)
  , conf(faabric::util::getSystemConfig())
  , reg(faabric::snapshot::getSnapshotRegistry())
  , broker(faabric::transport::getPointToPointBroker())
//   , cpuRecordStart(std::chrono::steady_clock::now())
//   , instancesLoadState(maxSamples)
{
    executeBatchsize = conf.batchSize;
    // Start the reaper thread
    reaperThread.start(conf.reaperIntervalSeconds);
    // batchTimerThread = std::thread(&Scheduler::batchTimerCheck, this);
    setResultThread = std::thread(&Scheduler::setMessageResults, this);
    stopCpuMonitor = false;
    cpuMonitorThread = std::thread(&Scheduler::cpuMonitorLoop, this);

    dispatchChainedMsgsThread =
      std::thread(&Scheduler::dispatchChainedMsgs, this);

    fluxWorkerSlots =
      std::max(1, static_cast<int>(std::thread::hardware_concurrency()));
    decentralScheduler.setFluxLocalLoadProvider(
      [this](const std::string& userFuncPar) {
          return fluxLocalLoadOf(userFuncPar);
      });
    decentralScheduler.setFluxLocalWorkProvider([this]() {
        return fluxLocalWorkOf(decentralScheduler.fluxAdmitWaitUs());
    });
    decentralScheduler.setPheromoneIdleProvider([this]() {
        int queued = 0;
        {
            faabric::util::SharedLock lock(waitingQueuesMx);
            for (const auto& [_, queue] : waitingQueues) {
                queued += queue->getMessagesCount();
            }
        }
        // Plain Pheromone's executors are max_executors per worker; with
        // Flux's state, the worker's as ModeFlux caps them.
        int executors = decentralScheduler.fluxOwnsUnits()
                          ? static_cast<int>(fluxExecutorCap())
                          : maxExecutors;
        std::lock_guard<std::mutex> lock(fluxParidxRunMx);
        return executors - fluxRunningTotal - queued;
    });
    fluxRebalanceThread = std::thread(&Scheduler::fluxRebalanceLoop, this);
    pheromoneForwardThread =
      std::thread(&Scheduler::pheromoneForwardLoop, this);

    // Initialize the dispatch worker pool
    int numDispatchers = 4;
    for (int i = 0; i < numDispatchers; ++i) {
        dispatchThreads.emplace_back(&Scheduler::dispatchWorkerLoop, this);
    }
}

Scheduler::~Scheduler()
{
    if (!_isShutdown) {
        SPDLOG_ERROR("Destructing scheduler without shutting down first");
    }
    // Stop the batch timer thread
    stopBatchTimer = true;
    resultsWake.notify();
    // if (batchTimerThread.joinable()) {
    //     batchTimerThread.join();
    // }
    if (setResultThread.joinable()) {
        setResultThread.join();
    }
    stopCpuMonitor = true;
    if (cpuMonitorThread.joinable()) {
        cpuMonitorThread.join();
    }
    stopThreadTimer = true;
    chainedWake.notify();
    if (dispatchChainedMsgsThread.joinable()) {
        dispatchChainedMsgsThread.join();
    }
    if (fluxRebalanceThread.joinable()) {
        fluxRebalanceThread.join();
    }
    if (pheromoneForwardThread.joinable()) {
        pheromoneForwardThread.join();
    }

    // Safely shutdown dispatch threads
    {
        std::lock_guard<std::mutex> lock(dispatchMx);
        stopDispatcher = true;
    }
    dispatchCv.notify_all();
    // for (size_t i = 0; i < dispatchThreads.size(); ++i) {
    //     readyDispatchQueue.enqueue("");
    // }
    for (auto& t : dispatchThreads) {
        if (t.joinable())
            t.join();
    }
}

void Scheduler::addHostToGlobalSet(
  const std::string& hostIp,
  std::shared_ptr<faabric::HostResources> overwriteResources)
{
    // Build register host request. Setting the overwrite flag means that we
    // will overwrite whatever records the planner has on this host. We only
    // set it when calling this method for a different host (e.g. in the tests)
    // or when passing an overwrited host-resources (e.g. when calling
    // setThisHostResources)
    auto req = std::make_shared<faabric::planner::RegisterHostRequest>();
    req->mutable_host()->set_ip(hostIp);
    req->set_overwrite(false);
    if (overwriteResources != nullptr) {
        req->mutable_host()->set_slots(overwriteResources->slots());
        req->mutable_host()->set_usedslots(overwriteResources->usedslots());
        req->set_overwrite(true);
    } else if (hostIp == thisHost) {
        req->mutable_host()->set_slots(faabric::util::getUsableCores());
        req->mutable_host()->set_usedslots(0);
        if (conf.overWriteSlots != 0) {
            req->mutable_host()->set_slots(conf.overWriteSlots);
        }
    }

    auto registerHostResult =
      faabric::planner::getPlannerClient().registerHost(req);
    int plannerTimeout = std::get<0>(registerHostResult);

    auto hostSync = std::get<1>(registerHostResult);
    if (!hostSync) {
        SPDLOG_ERROR("Host {} not registered in planner", hostIp);
        throw std::runtime_error("Host not registered in planner");
    }
    auto& hostMap = std::get<2>(registerHostResult);
    updateHosts(hostMap);

    // Once the host is registered, set-up a periodic thread to send a heart-
    // beat to the planner. Note that this method may be called multiple times
    // during the tests, so we only set the scheduler's variable if we are
    // actually registering this host. Also, only start the keep-alive thread
    // if not in test mode
    if (hostIp == thisHost && !faabric::util::isTestMode()) {
        keepAliveThread.setRequest(req);
        keepAliveThread.start(plannerTimeout / 2);
    }
}

void Scheduler::addHostToGlobalSet()
{
    addHostToGlobalSet(thisHost);
}

void Scheduler::removeHostFromGlobalSet(const std::string& hostIp)
{
    auto req = std::make_shared<faabric::planner::RemoveHostRequest>();
    bool isThisHost =
      hostIp == thisHost && keepAliveThread.thisHostReq != nullptr;
    if (isThisHost) {
        *req->mutable_host() = *keepAliveThread.thisHostReq->mutable_host();
    } else {
        req->mutable_host()->set_ip(hostIp);
    }

    faabric::planner::getPlannerClient().removeHost(req);

    // Clear the keep alive thread
    if (isThisHost) {
        keepAliveThread.stop();
    }
}

void Scheduler::resetThreadLocalCache()
{
    SPDLOG_DEBUG("Resetting scheduler thread-local cache");
}

void Scheduler::reset()
{
    SPDLOG_DEBUG("Resetting scheduler");
    resetThreadLocalCache();

    // Stop the reaper thread
    reaperThread.stop();

    stopBatchTimer = true;
    resultsWake.notify();
    // if (batchTimerThread.joinable()) {
    //     batchTimerThread.join();
    // }
    if (setResultThread.joinable()) {
        setResultThread.join();
    }

    stopThreadTimer = true;
    chainedWake.notify();
    if (dispatchChainedMsgsThread.joinable()) {
        dispatchChainedMsgsThread.join();
    }
    if (fluxRebalanceThread.joinable()) {
        fluxRebalanceThread.join();
    }
    if (pheromoneForwardThread.joinable()) {
        pheromoneForwardThread.join();
    }

    // Drop the pools, then shut their executors down outside any lock: an
    // executor finishing meanwhile finds its pool gone and is not taken back.
    std::unordered_map<std::string, std::shared_ptr<ExecutorPool>> pools;
    {
        faabric::util::FullLock lock(executorPoolsMx);
        pools.swap(executorPools);
    }
    for (auto& [key, pool] : pools) {
        std::vector<std::shared_ptr<faabric::executor::Executor>> execs;
        {
            std::lock_guard<std::mutex> lock(pool->mx);
            for (auto& [ptr, exec] : pool->all) {
                execs.push_back(exec);
            }
            pool->all.clear();
            pool->idle.clear();
        }
        for (auto& e : execs) {
            e->shutdown();
        }
    }

    runningExecutors.store(0);

    // faabric::util::FullLock cpuLock(cpuRecordMx);
    // cpuScheduleTime = 0;
    // cpuRecordStart = std::chrono::steady_clock::now();
    // while (!cpuRecordHistory.empty()) {
    //     cpuRecordHistory.pop();
    // }
    // runningThreads.clear();
    // threadClockStartMap.clear();
    // cpuLock.unlock();

    // Clear the point to point broker
    broker.clear();

    // Clear the clients
    clearFunctionCallClients();
    clearSnapshotClients();
    faabric::planner::getPlannerClient().clearCache();

    faabric::util::FullLock lock(mx);
    faabric::util::FullLock msgMapLock(scheduledMsgsMapMx);

    // Ensure host is set correctly
    thisHost = faabric::util::getSystemConfig().endpointHost;

    // Reset scheduler state
    threadResultMessages.clear();

    // Records
    recordedMessages.clear();

    // Restart reaper thread
    reaperThread.start(conf.reaperIntervalSeconds);

    waitingQueues.clear();
    // partitionedWaitingQueues.clear();
    {
        faabric::util::FullLock chainedCallMsgslock(chainedCallMsgsMx);
        chainedCallMsgs.clear();
    }
    // Not left paused by a re-plan the planner never finished.
    replanPauseStartUs.store(0, std::memory_order_release);
    isUpdateState.store(false, std::memory_order_release);
    {
        faabric::util::FullLock migrateStateLock(migratedStateMapMx);
        migratedStateMap.clear();
    }
    {
        std::lock_guard<std::mutex> migrationLock(migrationMx);
        receivedMigrationSources.clear();
    }
    {
        std::unique_ptr<faabric::MessageBatch> leftover;
        while (migratedMsgs.try_dequeue(leftover)) {
        }
    }
    {
        faabric::util::FullLock setResultMsgslock(setResultMsgsMx);
        setResultMsgs.clear();
    }
    decentralScheduler.setClusterWorkerStats({});

    scheduledMsgsMap.clear();
    maxReplicasMap.clear();
    {
        faabric::util::FullLock lock(fluxKnownUnitsMx);
        fluxKnownUnits.clear();
    }
    clearFluxMigrationState();
    {
        std::lock_guard<std::mutex> lock(fluxEdgeMx);
        fluxEdgeSetOff.clear();
        fluxEdgeRatePerSec.clear();
        fluxEdgeWindowStartUs = 0;
    }
    {
        std::lock_guard<std::mutex> lock(fluxParidxRunMx);
        fluxParidxLoad.clear();
        fluxOperatorRunning.clear();
        fluxRunningTotal = 0;
        fluxSharedCapWaiting = false;
    }
    {
        // The queues are gone. A dispatcher still working on one finds it
        // missing and moves on.
        std::lock_guard<std::mutex> lock(dispatchMx);
        dispatchPending.clear();
    }
    {
        // The executors are shut down by now, so no batch holds any of these.
        faabric::util::FullLock lock(fluxUnitLocksMx);
        fluxUnitLocks.clear();
    }
    fluxMigrationCostUs = 0;
    fluxSpillRequests = 0;
    {
        std::lock_guard<std::mutex> lock(fluxMergeMx);
        fluxMergeAdvice.clear();
    }
    {
        std::lock_guard<std::mutex> lock(fluxParidxRunMx);
        fluxUnitRates.clear();
        fluxUnitWindowStartUs = 0;
        // What the cores carried says nothing about the next run.
        fluxCapacitySamples.clear();
        fluxCapacityLastRollUs = 0;
        fluxCapacityLastCpuNs = -1;
        fluxQueueWaitSumUs.store(0, std::memory_order_relaxed);
        fluxQueueWaitCount.store(0, std::memory_order_relaxed);
        fluxBusyLastPeriod.store(false, std::memory_order_relaxed);
        fluxBusyPeriods.clear();
        fluxCalmPeriods = 0;
        fluxAdviceArrived.store(false, std::memory_order_relaxed);
        fluxQueueWaitLastUs.store(0, std::memory_order_relaxed);
        // What the last run's workers carried says nothing about the next.
        fluxObservedCapacitySlots.store(0, std::memory_order_relaxed);
        fluxOccupiedExecutors.store(0, std::memory_order_relaxed);
        fluxBusyCores.store(0, std::memory_order_relaxed);
        fluxCapacitySlots.store(0, std::memory_order_relaxed);
    }
    fluxCounters.reset();
    fluxOverhead.reset();

    // This function is called when planner flush executors. In this case,
    // planner didn't flush the hostmap, the scheduler also should not flush it.
    // registeredHostsMap.clear();
    // hostMap.clear();
    activeHosts = hostMap;

    stopBatchTimer = false;
    // batchTimerThread = std::thread(&Scheduler::batchTimerCheck, this);
    setResultThread = std::thread(&Scheduler::setMessageResults, this);

    stopThreadTimer = false;
    dispatchChainedMsgsThread =
      std::thread(&Scheduler::dispatchChainedMsgs, this);
    fluxRebalanceThread = std::thread(&Scheduler::fluxRebalanceLoop, this);
    pheromoneForwardThread =
      std::thread(&Scheduler::pheromoneForwardLoop, this);

    faabric::util::FullLock rflock(reconfigMx);
    decentralScheduler.resetScheduler();

    currentMigrationVersion = 0;
    receivedMigrationSources.clear();

    runtimeStats.reset();

    faabric::state::getGlobalState().resetPersistentLockState();
    faabric::state::getGlobalState().persistentLock = false;
}

void Scheduler::shutdown()
{
    reset();
    reaperThread.stop();
    removeHostFromGlobalSet(thisHost);
    _isShutdown = true;
}

void SchedulerReaperThread::doWork()
{
    getScheduler().reapStaleExecutors();
}

int Scheduler::reapStaleExecutors()
{
    std::vector<std::shared_ptr<ExecutorPool>> pools;
    {
        faabric::util::SharedLock lock(executorPoolsMx);
        for (const auto& [key, pool] : executorPools) {
            pools.push_back(pool);
        }
    }

    // Only idle executors are candidates, so nothing running is ever reaped,
    // and taking them out of the pool first means nothing hands them out
    // while they shut down -- which happens outside every lock, as it waits
    // for the executor's threads and tears down its module.
    std::vector<std::shared_ptr<faabric::executor::Executor>> toShutdown;
    for (auto& pool : pools) {
        std::lock_guard<std::mutex> lock(pool->mx);
        std::erase_if(pool->idle, [&](faabric::executor::Executor* exec) {
            long millisSinceLastExec = exec->getMillisSinceLastExec();
            if (millisSinceLastExec < conf.boundTimeout) {
                SPDLOG_TRACE("Not reaping {}, last exec {}ms ago (limit {}ms)",
                             exec->id,
                             millisSinceLastExec,
                             conf.boundTimeout);
                return false;
            }
            SPDLOG_TRACE("Reaping {}, last exec {}ms ago (limit {}ms)",
                         exec->id,
                         millisSinceLastExec,
                         conf.boundTimeout);
            auto it = pool->all.find(exec);
            if (it != pool->all.end()) {
                toShutdown.push_back(it->second);
                pool->all.erase(it);
            }
            return true;
        });
    }

    for (auto& exec : toShutdown) {
        exec->shutdown();
    }

    if (toShutdown.empty()) {
        SPDLOG_DEBUG("No executors to reap");
    }
    return static_cast<int>(toShutdown.size());
}

long Scheduler::getFunctionExecutorCount(const faabric::Message& msg)
{
    auto pool = getExecutorPool(executorPoolKey(msg), false);
    if (pool == nullptr) {
        return 0;
    }
    std::lock_guard<std::mutex> lock(pool->mx);
    return static_cast<long>(pool->all.size());
}

std::shared_ptr<Scheduler::ExecutorPool> Scheduler::getExecutorPool(
  const std::string& key,
  bool create)
{
    {
        faabric::util::SharedLock lock(executorPoolsMx);
        auto it = executorPools.find(key);
        if (it != executorPools.end()) {
            return it->second;
        }
    }
    if (!create) {
        return nullptr;
    }
    faabric::util::FullLock lock(executorPoolsMx);
    auto [it, inserted] =
      executorPools.try_emplace(key, std::make_shared<ExecutorPool>());
    return it->second;
}

void Scheduler::returnExecutor(faabric::executor::Executor* executor)
{
    auto pool =
      getExecutorPool(executorPoolKey(executor->getBoundMessage()), false);
    if (pool == nullptr) {
        // Its pool was dropped by a reset: the executor is being shut down.
        return;
    }
    std::lock_guard<std::mutex> lock(pool->mx);
    if (pool->all.contains(executor)) {
        pool->idle.push_back(executor);
    }
}

std::string Scheduler::executorPoolKey(const faabric::Message& msg) const
{
    if (scheduleMode == faabric::batch_scheduler::ModeFlux) {
        return faabric::util::funcToString(msg, false);
    }
    return faabric::util::funcParToString(msg, false);
}

void Scheduler::advanceFluxLoad(FluxParidxLoad& load, int64_t nowUs)
{
    if (load.windowStartUs == 0) {
        load.windowStartUs = nowUs;
    }
    if (load.lastChangeUs > 0 && nowUs > load.lastChangeUs) {
        load.runningIntegralUs +=
          static_cast<double>(load.running) * (nowUs - load.lastChangeUs);
    }
    load.lastChangeUs = nowUs;
}

namespace {
// user/func/par (executor and run-slot keys) to user_func_par (queue keys,
// and the keys of the stats). User and function names contain no '/'.
std::string fluxQueueKeyOf(const std::string& funcParStr)
{
    std::string key = funcParStr;
    std::replace(key.begin(), key.end(), '/', '_');
    return key;
}

std::string fluxFuncParStrOf(const std::string& userFuncPar)
{
    auto [user, func, par] = faabric::util::splitUserFuncPar(userFuncPar);
    return user + "/" + func + "/" + par;
}

// user/func/par to user/func: the operator, whose paridx share its run slots.
std::string fluxOperatorOf(const std::string& funcParStr)
{
    return funcParStr.substr(0, funcParStr.rfind('/'));
}
}

bool Scheduler::reserveParidxRunFlux(const std::string& funcParStr)
{
    {
        std::lock_guard<std::mutex> lock(fluxParidxRunMx);
        auto& load = fluxParidxLoad[funcParStr];
        int& operatorRunning = fluxOperatorRunning[fluxOperatorOf(funcParStr)];
        // Plain Pheromone has a fixed set of executors per worker, whatever
        // runs on them. ModeFlux, and Pheromone with Flux's state, cap the
        // worker as a whole only if asked to.
        int workerCap = !decentralScheduler.fluxOwnsUnits()
                          ? maxExecutors
                          : fluxWorkerExecutors.load(std::memory_order_relaxed);
        bool workerFree = workerCap <= 0 || fluxRunningTotal < workerCap;
        bool operatorFree = operatorRunning < maxExecutors;
        if (workerFree && operatorFree) {
            advanceFluxLoad(load,
                            faabric::util::getGlobalClock().epochMicros());
            load.running++;
            operatorRunning++;
            fluxRunningTotal++;
            return true;
        }
        // Held back by batches of other queues -- the worker's cap, or the
        // operator's while other paridx of it run here -- rather than only
        // by its own, whose end wakes it anyway: whichever of those ends next
        // frees the slot, and must wake this queue too.
        if ((!workerFree && operatorFree) ||
            (!operatorFree && load.running < operatorRunning)) {
            fluxSharedCapWaiting = true;
        }
    }
    // At the cap: this queue will not drain until one of its batches ends.
    logFluxExecutorCensus(funcParStr);
    return false;
}

bool Scheduler::releaseParidxRunFlux(const std::string& funcParStr)
{
    std::lock_guard<std::mutex> lock(fluxParidxRunMx);
    auto it = fluxParidxLoad.find(funcParStr);
    if (it != fluxParidxLoad.end() && it->second.running > 0) {
        advanceFluxLoad(it->second,
                        faabric::util::getGlobalClock().epochMicros());
        it->second.running--;
        releaseOperatorRunFlux(funcParStr);
        fluxRunningTotal = std::max(0, fluxRunningTotal - 1);
    }
    return std::exchange(fluxSharedCapWaiting, false);
}

void Scheduler::releaseOperatorRunFlux(const std::string& funcParStr)
{
    auto it = fluxOperatorRunning.find(fluxOperatorOf(funcParStr));
    if (it != fluxOperatorRunning.end() && --it->second <= 0) {
        fluxOperatorRunning.erase(it);
    }
}

bool Scheduler::finishParidxRunFlux(const std::string& funcParStr, int requests)
{
    std::lock_guard<std::mutex> lock(fluxParidxRunMx);
    auto it = fluxParidxLoad.find(funcParStr);
    if (it != fluxParidxLoad.end()) {
        advanceFluxLoad(it->second,
                        faabric::util::getGlobalClock().epochMicros());
        if (it->second.running > 0) {
            it->second.running--;
            releaseOperatorRunFlux(funcParStr);
            fluxRunningTotal = std::max(0, fluxRunningTotal - 1);
        }
        it->second.finished += std::max(1, requests);
    }
    return std::exchange(fluxSharedCapWaiting, false);
}

void Scheduler::rollFluxParidxWindows()
{
    // Whether requests wait here now, before taking fluxParidxRunMx.
    bool queued = false;
    {
        faabric::util::SharedLock lock(waitingQueuesMx);
        for (const auto& [userFuncPar, queue] : waitingQueues) {
            if (queue->getMessagesCount() > 0) {
                queued = true;
                break;
            }
        }
    }
    int64_t nowUs = faabric::util::getGlobalClock().epochMicros();
    // Everything this process ran, executors and the rest alike.
    int64_t cpuNs = faabric::util::getCpuTimeNano(CLOCK_PROCESS_CPUTIME_ID);
    std::lock_guard<std::mutex> lock(fluxParidxRunMx);
    // Executor time held over the window, by every paridx together.
    double occupiedUs = 0;
    for (auto& [funcParStr, load] : fluxParidxLoad) {
        advanceFluxLoad(load, nowUs);
        int64_t windowUs = nowUs - load.windowStartUs;
        if (windowUs <= 0) {
            continue;
        }
        occupiedUs += load.runningIntegralUs;
        load.ratePerSec = load.finished * 1e6 / windowUs;
        if (load.finished > 0) {
            // Little's law: batches in flight over requests per second is
            // the time each request holds a run slot.
            double avgRunning = load.runningIntegralUs / windowUs;
            load.slotTimeUs = avgRunning * 1e6 / load.ratePerSec;
        }
        load.arrivalRatePerSec = load.arrived * 1e6 / windowUs;
        load.externalArrivalRatePerSec = load.arrivedExternal * 1e6 / windowUs;
        load.windowStartUs = nowUs;
        load.runningIntegralUs = 0;
        load.finished = 0;
        load.arrived = 0;
        load.arrivedExternal = 0;
    }

    if (fluxUnitWindowStartUs > 0 && nowUs > fluxUnitWindowStartUs) {
        int64_t windowUs = nowUs - fluxUnitWindowStartUs;
        for (auto& [unitKey, rate] : fluxUnitRates) {
            rate.ratePerSec = rate.arrived * 1e6 / windowUs;
            rate.arrived = 0;
        }
    }
    fluxUnitWindowStartUs = nowUs;

    {
        std::lock_guard<std::mutex> edgeLock(fluxEdgeMx);
        if (fluxEdgeWindowStartUs > 0 && nowUs > fluxEdgeWindowStartUs) {
            int64_t windowUs = nowUs - fluxEdgeWindowStartUs;
            fluxEdgeRatePerSec.clear();
            for (auto& [edge, setOff] : fluxEdgeSetOff) {
                if (setOff > 0) {
                    fluxEdgeRatePerSec[edge] = setOff * 1e6 / windowUs;
                }
            }
            fluxEdgeSetOff.clear();
        }
        fluxEdgeWindowStartUs = nowUs;
    }

    rollFluxCapacity(nowUs, cpuNs, occupiedUs, queued);
}

void Scheduler::recordChainedCallsFlux(
  const std::map<std::string, int64_t>& edges)
{
    if (scheduleMode != faabric::batch_scheduler::ModeFlux || edges.empty()) {
        return;
    }
    auto dag = decentralScheduler.getFluxDag();
    if (dag->sharedChildOps.empty()) {
        return;
    }
    std::lock_guard<std::mutex> lock(fluxEdgeMx);
    for (const auto& [edge, setOff] : edges) {
        auto pos = edge.find('>');
        if (pos != std::string::npos &&
            dag->sharedChildOps.contains(edge.substr(pos + 1))) {
            fluxEdgeSetOff[edge] += setOff;
        }
    }
}

void Scheduler::rollFluxCapacity(int64_t nowUs,
                                 int64_t cpuNs,
                                 double occupiedUs,
                                 bool queued)
{
    // The period just closed: busy if what started then waited
    // fluxBusyWaitMs on average, or nothing started while requests waited.
    // Busy says only that requests wait here: it is what this worker's
    // excess (excessWorkUsFlux) and its merges go by. Saturated is busy with
    // fluxSaturatedOccupancyPct of its executor cap held over the period:
    // requests waited although it ran about all it can. Only then are the
    // batches it ran what it can carry. Requests that wait while executors
    // stand idle -- an operator that cannot start more at once, units being
    // handed over, executors still starting -- say nothing of that: more
    // work of other operators would still run.
    int64_t waitSumUs = fluxQueueWaitSumUs.exchange(0);
    int64_t waitCount = fluxQueueWaitCount.exchange(0);
    if (fluxCapacityLastRollUs > 0 && nowUs > fluxCapacityLastRollUs) {
        int64_t periodUs = nowUs - fluxCapacityLastRollUs;
        int64_t busyWaitUs =
          static_cast<int64_t>(
            std::max(0, fluxBusyWaitMs.load(std::memory_order_relaxed))) *
          1000;
        bool busy = waitCount > 0 ? waitSumUs >= busyWaitUs * waitCount
                                  : queued && periodUs >= busyWaitUs;
        fluxBusyLastPeriod.store(busy, std::memory_order_relaxed);
        fluxQueueWaitLastUs.store(
          waitCount > 0 ? static_cast<double>(waitSumUs) / waitCount
                        : (queued ? static_cast<double>(periodUs) : 0.0),
          std::memory_order_relaxed);
        double saturatedSlots =
          fluxExecutorCap() *
          std::clamp(
            fluxSaturatedOccupancyPct.load(std::memory_order_relaxed), 0, 100) /
          100.0;
        bool saturated =
          busy && static_cast<double>(occupiedUs) >= saturatedSlots * periodUs;
        if (saturated && fluxDynamicCapacityOn()) {
            fluxCalmPeriods = 0;
            // Over the last fluxCapacityBusyPeriods saturated periods,
            // weighted by their length.
            fluxBusyPeriods.emplace_back(periodUs, occupiedUs);
            size_t keep = static_cast<size_t>(std::max(
              1, fluxCapacityBusyPeriods.load(std::memory_order_relaxed)));
            while (fluxBusyPeriods.size() > keep) {
                fluxBusyPeriods.pop_front();
            }
            int64_t busySpanUs = 0;
            double busyHeldUs = 0;
            for (const auto& [spanUs, heldUs] : fluxBusyPeriods) {
                busySpanUs += spanUs;
                busyHeldUs += heldUs;
            }
            fluxObservedCapacitySlots.store(
              std::clamp(busyHeldUs / busySpanUs, 1.0, fluxExecutorCap()),
              std::memory_order_relaxed);
            SPDLOG_DEBUG("Flux {} saturated: {:.1f} ms queue wait over {} "
                         "starts, {:.1f} batches running on average",
                         thisHost,
                         waitCount > 0 ? waitSumUs / 1000.0 / waitCount : 0.0,
                         waitCount,
                         occupiedUs / periodUs);
        } else if (fluxDynamicCapacityOn()) {
            // Not saturated: what it last measured stands for
            // fluxCapacityRecoverPeriods periods in a row. From then on,
            // each moves it halfway to the cap, and the saturated periods it
            // came from are dropped, so that the next one measures it
            // afresh. The planner then sends it more; if it cannot carry
            // that, it is saturated again, and measured.
            fluxCalmPeriods++;
            int recoverAfter =
              fluxCapacityRecoverPeriods.load(std::memory_order_relaxed);
            double observed =
              fluxObservedCapacitySlots.load(std::memory_order_relaxed);
            double cap = fluxExecutorCap();
            if (recoverAfter > 0 && fluxCalmPeriods >= recoverAfter &&
                observed > 0 && observed < cap) {
                double raised = observed + (cap - observed) / 2;
                if (cap - raised < 0.5) {
                    raised = cap;
                }
                fluxBusyPeriods.clear();
                fluxObservedCapacitySlots.store(raised,
                                                std::memory_order_relaxed);
                SPDLOG_DEBUG("Flux {} not saturated for {} periods: capacity "
                             "{:.1f} -> {:.1f} slots",
                             thisHost,
                             fluxCalmPeriods,
                             observed,
                             raised);
            }
        }
    }

    // A window's executor time held, and the CPU time the process took
    // meanwhile. The first roll only marks where the next window starts.
    if (fluxCapacityLastRollUs > 0 && nowUs > fluxCapacityLastRollUs &&
        cpuNs >= 0 && fluxCapacityLastCpuNs >= 0 &&
        cpuNs >= fluxCapacityLastCpuNs) {
        fluxCapacitySamples.push_back(
          { nowUs - fluxCapacityLastRollUs,
            occupiedUs,
            static_cast<double>(cpuNs - fluxCapacityLastCpuNs) / 1000.0 });
    }
    fluxCapacityLastRollUs = nowUs;
    fluxCapacityLastCpuNs = cpuNs;

    // Only the last kFluxCapacityWindowSec of them.
    const int64_t windowUs =
      static_cast<int64_t>(
        faabric::batch_scheduler::StateAwareScheduler::kFluxCapacityWindowSec) *
      1000000;
    int64_t spanUs = 0;
    double heldUs = 0;
    double busyUs = 0;
    for (const auto& sample : fluxCapacitySamples) {
        spanUs += sample.spanUs;
        heldUs += sample.occupiedUs;
        busyUs += sample.cpuUs;
    }
    while (fluxCapacitySamples.size() > 1 &&
           spanUs - fluxCapacitySamples.front().spanUs >= windowUs) {
        const auto& front = fluxCapacitySamples.front();
        spanUs -= front.spanUs;
        heldUs -= front.occupiedUs;
        busyUs -= front.cpuUs;
        fluxCapacitySamples.pop_front();
    }
    if (spanUs <= 0) {
        return;
    }

    double capacity = fluxCapacitySlotsNow();
    fluxOccupiedExecutors.store(heldUs / spanUs, std::memory_order_relaxed);
    fluxBusyCores.store(busyUs / spanUs, std::memory_order_relaxed);
    fluxCapacitySlots.store(capacity, std::memory_order_relaxed);
    SPDLOG_DEBUG("Flux {} over {:.1f}s: {:.1f} executors held, {:.2f} cores "
                 "busy; {:.1f} slots ({})",
                 thisHost,
                 spanUs / 1e6,
                 heldUs / spanUs,
                 busyUs / spanUs,
                 capacity,
                 fluxObservedCapacitySlots.load(std::memory_order_relaxed) > 0
                   ? "observed"
                   : "cap");
}

double Scheduler::fluxExecutorCap() const
{
    int workerCap = fluxWorkerExecutors.load(std::memory_order_relaxed);
    return static_cast<double>(workerCap > 0 ? workerCap
                                             : std::max(1, maxExecutors));
}

bool Scheduler::fluxDynamicCapacityOn() const
{
    return scheduleMode == faabric::batch_scheduler::ModeFlux &&
           decentralScheduler.fluxOwnsUnits();
}

double Scheduler::fluxCapacitySlotsNow() const
{
    double slots = std::max(1, fluxWorkerSlots);
    if (fluxDynamicCapacityOn()) {
        // As observed over the last busy period, or the cap until then.
        double observed =
          fluxObservedCapacitySlots.load(std::memory_order_relaxed);
        slots = observed > 0 ? observed : fluxExecutorCap();
    }
    // Never more than the worker will run at once.
    int workerCap = fluxWorkerExecutors.load(std::memory_order_relaxed);
    if (workerCap > 0 && decentralScheduler.fluxOwnsUnits()) {
        slots = std::min(slots, static_cast<double>(workerCap));
    }
    return slots;
}

void Scheduler::countFluxArrivals(const std::map<std::string, int>& perParidx,
                                  const std::map<std::string, int>& perUnit,
                                  bool external)
{
    if (perParidx.empty() && perUnit.empty()) {
        return;
    }
    int64_t nowUs = faabric::util::getGlobalClock().epochMicros();
    std::lock_guard<std::mutex> lock(fluxParidxRunMx);
    for (const auto& [funcParStr, n] : perParidx) {
        auto& load = fluxParidxLoad[funcParStr];
        advanceFluxLoad(load, nowUs);
        load.arrived += n;
        if (external) {
            load.arrivedExternal += n;
        }
    }
    for (const auto& [unitKey, n] : perUnit) {
        fluxUnitRates[unitKey].arrived += n;
    }
}

std::pair<double, double> Scheduler::fluxWorkRates(
  const std::map<std::string, FluxParidxLoad>& loads)
{
    double arrivalWorkUs = 0;
    double processWorkUs = 0;
    for (const auto& [funcParStr, load] : loads) {
        arrivalWorkUs += load.arrivalRatePerSec * load.slotTimeUs;
        processWorkUs += load.ratePerSec * load.slotTimeUs;
    }
    return { arrivalWorkUs, processWorkUs };
}

std::map<std::string, Scheduler::FluxParidxLoad>
Scheduler::snapshotFluxParidxLoads()
{
    std::lock_guard<std::mutex> lock(fluxParidxRunMx);
    return fluxParidxLoad;
}

faabric::batch_scheduler::StateAwareScheduler::FluxLocalLoad
Scheduler::fluxLocalLoadOf(const std::string& userFuncPar)
{
    faabric::batch_scheduler::StateAwareScheduler::FluxLocalLoad local;
    {
        faabric::util::SharedLock lock(waitingQueuesMx);
        auto it = waitingQueues.find(userFuncPar);
        if (it != waitingQueues.end()) {
            local.queued = it->second->getMessagesCount();
        }
    }

    int running = 0;
    int runningTotal = 0;
    {
        std::lock_guard<std::mutex> lock(fluxParidxRunMx);
        std::string funcParStr = fluxFuncParStrOf(userFuncPar);
        auto it = fluxParidxLoad.find(funcParStr);
        if (it != fluxParidxLoad.end()) {
            local.slotTimeUs = it->second.slotTimeUs;
        }
        auto opIt = fluxOperatorRunning.find(fluxOperatorOf(funcParStr));
        if (opIt != fluxOperatorRunning.end()) {
            running = opIt->second;
        }
        runningTotal = fluxRunningTotal;
    }

    // Batches that could start now: the operator's free run slots, but no
    // more than the worker's cap leaves, if it has one.
    bool workerSlotFree =
      runningExecutors.load(std::memory_order_relaxed) < fluxCapacitySlotsNow();
    int freeBatches = std::max(0, maxExecutors - running);
    int workerCap = fluxWorkerExecutors.load(std::memory_order_relaxed);
    if (workerCap > 0) {
        freeBatches =
          std::min(freeBatches, std::max(0, workerCap - runningTotal));
    }
    local.freeRequests =
      workerSlotFree ? freeBatches * std::max(1, executeBatchsize) : 0;
    return local;
}

Scheduler::FluxWorkerWork Scheduler::fluxWorkerWorkOf()
{
    FluxWorkerWork work;
    auto loads = snapshotFluxParidxLoads();
    auto snapshot = decentralScheduler.getClusterSnapshot();
    auto dag = decentralScheduler.getFluxDag();
    bool noDownstream = decentralScheduler.fluxDisabled(
      faabric::batch_scheduler::StateAwareScheduler::kFluxDisableDownstream);

    // A request's executor time here with that of what it sets off here.
    auto chainUsOf = [&](const std::string& userFuncPar,
                         const std::string& userFunc,
                         double slotTimeUs) {
        if (slotTimeUs <= 0) {
            slotTimeUs = snapshot->slotTimeOf(userFuncPar);
        }
        return slotTimeUs > 0 ? slotTimeUs + snapshot->downstreamOf(userFunc)
                              : 0;
    };
    auto operatorOf = [](const std::string& userFuncPar) {
        auto [user, func, parStr] =
          faabric::util::splitUserFuncPar(userFuncPar);
        return user + "_" + func;
    };

    {
        faabric::util::SharedLock lock(waitingQueuesMx);
        for (const auto& [userFuncPar, queue] : waitingQueues) {
            int depth = queue->getMessagesCount();
            if (depth == 0) {
                continue;
            }
            auto it = loads.find(fluxFuncParStrOf(userFuncPar));
            double slotTimeUs = it != loads.end() ? it->second.slotTimeUs : 0;
            std::string userFunc = operatorOf(userFuncPar);
            double queuedUs =
              depth * chainUsOf(userFuncPar, userFunc, slotTimeUs);
            work.queuedUs += queuedUs;
            if (!dag->statefulOps.contains(userFunc)) {
                work.statelessQueuedUs += queuedUs;
            }
        }
    }

    for (const auto& [funcParStr, load] : loads) {
        std::string userFuncPar = fluxQueueKeyOf(funcParStr);
        std::string userFunc = operatorOf(userFuncPar);
        // What a local child's callers set off here is counted with them; only
        // what reaches it from elsewhere -- offloaded or migrated by another
        // worker -- is new work. Unless downstream work is ablated, and counts
        // for nothing in its callers.
        double ratePerSec =
          dag->localChildOps.contains(userFunc) && !noDownstream
            ? load.externalArrivalRatePerSec
            : load.arrivalRatePerSec;
        if (ratePerSec <= 0) {
            continue;
        }
        double arrivalUs =
          ratePerSec * chainUsOf(userFuncPar, userFunc, load.slotTimeUs);
        work.arrivalUsPerSec += arrivalUs;
        if (dag->statefulOps.contains(userFunc)) {
            work.pinnedUsPerSec += arrivalUs;
        }
    }
    return work;
}

faabric::batch_scheduler::StateAwareScheduler::FluxLocalWork
Scheduler::fluxLocalWorkOf(double horizonUs)
{
    // Its demand, as the planner counts it: all that is queued here, and the
    // stateful requests bound to arrive over `horizonUs`, scaled by how the
    // input rate has moved. Stateless requests still to arrive are decided
    // as they come, against this.
    // And when a request would start here: once what is queued is through,
    // at the slots the stateful work bound to arrive leaves -- none if it
    // was busy over its last period (excessWorkUsFlux).
    auto workerWork = fluxWorkerWorkOf();
    double scale = decentralScheduler.fluxInputRateScale();
    double slots = fluxCapacitySlotsNow();
    faabric::batch_scheduler::StateAwareScheduler::FluxLocalWork work;
    work.demandUs =
      workerWork.queuedUs + scale * workerWork.pinnedUsPerSec * horizonUs / 1e6;
    work.capacityUs = slots * horizonUs;
    work.queuedUs = workerWork.queuedUs;
    work.spareSlots = fluxBusyLastPeriod.load(std::memory_order_relaxed)
                        ? 0.0
                        : slots - scale * workerWork.pinnedUsPerSec / 1e6;
    return work;
}

faabric::FluxRoom Scheduler::fluxRoomNow()
{
    faabric::FluxRoom room;
    if (scheduleMode != faabric::batch_scheduler::ModeFlux ||
        !decentralScheduler.fluxOwnsUnits()) {
        return room;
    }
    // Its slots less the demand on them (fluxLocalWorkOf): over a
    // rebalancing period, for the planning; over the admission window, for
    // routing, with the slots the stateful work bound to arrive leaves free,
    // which that room grows back at.
    double horizonUs =
      (fluxRebalancePeriod > 0 ? fluxRebalancePeriod : 1000) * 1000.0;
    double tauUs = decentralScheduler.fluxAdmitWaitUs();
    auto workerWork = fluxWorkerWorkOf();
    double pinnedSlots =
      decentralScheduler.fluxInputRateScale() * workerWork.pinnedUsPerSec / 1e6;
    double slots = fluxCapacitySlotsNow();
    double spareSlots = slots - pinnedSlots;
    room.set_roomus(spareSlots * horizonUs - workerWork.queuedUs);
    room.set_busy(fluxBusyLastPeriod.load(std::memory_order_relaxed));
    room.set_admitus(spareSlots * tauUs - workerWork.queuedUs);
    room.set_spareslots(spareSlots);
    room.set_capacityslots(slots);
    return room;
}

void Scheduler::fillFluxWorkerStats(faabric::WorkerStats& out)
{
    {
        std::lock_guard<std::mutex> lock(fluxParidxRunMx);
        for (const auto& [funcParStr, load] : fluxParidxLoad) {
            std::string queueKey = fluxQueueKeyOf(funcParStr);
            (*out.mutable_paridxrunning())[queueKey] = load.running;
            if (load.slotTimeUs > 0) {
                (*out.mutable_paridxslottimeus())[queueKey] = load.slotTimeUs;
            }
            if (load.ratePerSec > 0) {
                (*out.mutable_paridxratepersec())[queueKey] = load.ratePerSec;
            }
        }
    }
    out.set_workerslots(fluxWorkerSlots);
    out.set_paridxcap(maxExecutors);
    // What the cores carried, always reported; the slots planned with only
    // when measured and in use (0 tells the others to take workerSlots).
    out.set_fluxoccupiedexecutors(
      fluxOccupiedExecutors.load(std::memory_order_relaxed));
    out.set_fluxbusycores(fluxBusyCores.load(std::memory_order_relaxed));
    out.set_fluxbusy(fluxBusyLastPeriod.load(std::memory_order_relaxed));
    out.set_fluxqueuewaitus(
      fluxQueueWaitLastUs.load(std::memory_order_relaxed));
    // The slots planned with here -- measured, or configured, and within the
    // worker's executor cap -- so that the planner and the other workers plan
    // with the same. 0 outside ModeFlux and under plain Pheromone.
    out.set_fluxcapacityslots(scheduleMode ==
                                    faabric::batch_scheduler::ModeFlux &&
                                  decentralScheduler.fluxOwnsUnits()
                                ? fluxCapacitySlotsNow()
                                : 0);
    {
        auto [arrivalWorkUs, processWorkUs] =
          fluxWorkRates(snapshotFluxParidxLoads());
        out.set_arrivalworkus(arrivalWorkUs);
        out.set_processworkus(processWorkUs);
        auto work = fluxWorkerWorkOf();
        out.set_queuedchainworkus(work.queuedUs);
        out.set_queuedstatelessworkus(work.statelessQueuedUs);
        // Of what arrives, only what must run here counts in its demand.
        out.set_arrivalchainworkus(work.pinnedUsPerSec);
    }
    {
        std::lock_guard<std::mutex> lock(fluxEdgeMx);
        for (const auto& [edge, rate] : fluxEdgeRatePerSec) {
            (*out.mutable_fluxedgeratepersec())[edge] = rate;
        }
    }

    auto* migration = out.mutable_fluxmigration();
    auto load = [](const std::atomic<int64_t>& counter) {
        return counter.load(std::memory_order_relaxed);
    };
    migration->set_handovers(load(fluxCounters.handovers));
    migration->set_failed(load(fluxCounters.failed));
    migration->set_outunits(load(fluxCounters.outUnits));
    migration->set_outstatereqs(load(fluxCounters.outStateReqs));
    migration->set_outstateless(load(fluxCounters.outStateless));
    migration->set_outstatebytes(load(fluxCounters.outStateBytes));
    migration->set_migrateus(load(fluxCounters.migrateUs));
    migration->set_inunits(load(fluxCounters.inUnits));
    migration->set_instatereqs(load(fluxCounters.inStateReqs));
    migration->set_instateless(load(fluxCounters.inStateless));
    migration->set_instatebytes(load(fluxCounters.inStateBytes));
    migration->set_fwdtombstone(load(fluxCounters.fwdTombstone));
    migration->set_fwdowner(load(fluxCounters.fwdOwner));
    migration->set_rerouted(load(fluxCounters.rerouted));
    migration->set_splitunits(load(fluxCounters.splitUnits));
    migration->set_mergeunits(load(fluxCounters.mergeUnits));
    migration->set_remigrations(load(fluxCounters.remigrations));
    migration->set_spilled(load(fluxCounters.spilled));

    auto* overhead = out.mutable_fluxoverhead();
    overhead->set_routingcpuns(load(fluxOverhead.routingCpuNs));
    overhead->set_routingwallns(load(fluxOverhead.routingWallNs));
    overhead->set_chainedsends(load(fluxOverhead.chainedSends));
    overhead->set_chainedsentrequests(load(fluxOverhead.chainedSentRequests));
    overhead->set_routedrequests(load(fluxOverhead.routedRequests));
    {
        auto tiers = decentralScheduler.fluxRouteTiers();
        overhead->set_routedspare(tiers.spare);
        overhead->set_routedrest(tiers.rest);
        overhead->set_routedheld(tiers.held);
    }
    overhead->set_rebalancecpuns(load(fluxOverhead.rebalanceCpuNs));
    overhead->set_rebalancerounds(load(fluxOverhead.rebalanceRounds));
    overhead->set_statscpuns(load(fluxOverhead.statsCpuNs));
    overhead->set_statsrounds(load(fluxOverhead.statsRounds));
    overhead->set_laststatsbytes(load(fluxOverhead.lastStatsBytes));
    overhead->set_handovers(load(fluxOverhead.handovers));
    overhead->set_prepareus(load(fluxOverhead.prepareUs));
    overhead->set_waitus(load(fluxOverhead.waitUs));
    overhead->set_packus(load(fluxOverhead.packUs));
    overhead->set_sendus(load(fluxOverhead.sendUs));
    overhead->set_flipus(load(fluxOverhead.flipUs));
    overhead->set_forwardus(load(fluxOverhead.forwardUs));
    overhead->set_parkedrequests(load(fluxOverhead.parkedRequests));
    overhead->set_resets(load(fluxOverhead.resets));
    overhead->set_resetus(load(fluxOverhead.resetUs));
    overhead->set_resetcpuns(load(fluxOverhead.resetCpuNs));
    overhead->set_dispatchbusyus(load(fluxOverhead.dispatchBusyUs));
    overhead->set_dispatchedbatches(load(fluxOverhead.dispatchedBatches));
    overhead->set_pendingwaitus(load(fluxOverhead.pendingWaitUs));
    overhead->set_pendingpicks(load(fluxOverhead.pendingPicks));
    overhead->set_dispatchers(static_cast<int32_t>(dispatchThreads.size()));
    overhead->set_lightresets(load(fluxOverhead.lightResets));
    overhead->set_resetcopiedbytes(load(fluxOverhead.resetCopiedBytes));
    overhead->set_resetzeroedbytes(load(fluxOverhead.resetZeroedBytes));
    overhead->set_resetdroppedbytes(load(fluxOverhead.resetDroppedBytes));
    overhead->set_grownresets(load(fluxOverhead.grownResets));
    overhead->set_execminorfaults(load(fluxOverhead.execMinorFaults));
    overhead->set_resetminorfaults(load(fluxOverhead.resetMinorFaults));
    overhead->set_faultbatches(load(fluxOverhead.faultBatches));
    migration->set_costus(fluxMigrationCostUs.load());

    // Units of state held here: every shard, and every paridx of a stateful
    // operator. Stateless operators are in the known set too, without state.
    std::vector<std::string> known;
    {
        faabric::util::SharedLock lock(fluxKnownUnitsMx);
        known.assign(fluxKnownUnits.begin(), fluxKnownUnits.end());
    }
    int held = 0;
    for (const auto& unitKey : known) {
        auto [userFuncPar, shardId] =
          faabric::batch_scheduler::StateAwareScheduler::splitFluxUnitKey(
            unitKey);
        auto [user, func, par] = faabric::util::splitUserFuncPar(userFuncPar);
        std::string userFunc = user + "_" + func;
        if (shardId < 0) {
            auto node = decentralScheduler.lookupNode(userFunc);
            if (node == nullptr ||
                node->type == faabric::batch_scheduler::NodeType::STATELESS) {
                continue;
            }
        }
        held++;
        (*out.mutable_fluxheldunits())[userFunc]++;
    }
    migration->set_heldunits(held);
}

bool Scheduler::registerApp(std::unique_ptr<batch_scheduler::Application> app)
{
    SPDLOG_INFO("Scheduler registers application {}", app->getName());
    faabric::util::FullLock lock(mx);
    faabric::util::FullLock rflock(reconfigMx);

    decentralScheduler.registerApp(std::move(app));
    return true;
}

// Enqueue the request messages from remote into local unprocess queue for
// further processing.
void Scheduler::enqueueMessageBatch(std::unique_ptr<faabric::MessageBatch> msgs,
                                    std::vector<faabric::ShardMove>* movedOut)
{
    // 1. Handle null input
    if (!msgs) {
        SPDLOG_WARN("Scheduler received a null message batch");
        return;
    }

    if (msgs->messages_size() == 0) {
        SPDLOG_DEBUG("Scheduler received an empty message batch");
        return;
    }

    // 2. Prepare the destination list and get the invokeHost
    std::list<std::unique_ptr<faabric::Message>> msgList;
    std::string invokeHost = msgs->invokehost();

    // 3. Efficiently move messages from the batch to the list
    // We use mutable_messages() to get non-const access to the repeated field.
    for (auto& msg : *msgs->mutable_messages()) {
        auto msgPtr = std::make_unique<faabric::Message>();
        msgPtr->Swap(&msg);
        msgList.push_back(std::move(msgPtr));
    }

    msgs->mutable_messages()->Clear();
    enqueueMessageBatch(std::move(msgList), invokeHost, false, movedOut);
}

std::unique_ptr<faabric::MessageBatch> convertListToBatch(
  std::list<std::unique_ptr<faabric::Message>>& msgList,
  const std::string& invokeHost)
{
    auto batch = std::make_unique<faabric::MessageBatch>();
    batch->set_invokehost(invokeHost);

    for (auto& msgPtr : msgList) {
        batch->mutable_messages()->AddAllocated(msgPtr.release());
    }

    msgList.clear();
    return batch;
}

void Scheduler::enqueueMessageBatch(
  std::list<std::unique_ptr<faabric::Message>> msgs,
  std::string invokeHost,
  bool locallyTriggered,
  std::vector<faabric::ShardMove>* movedOut)
{
    // If the scheduler is updating state information, we may need to transfer
    // them to other nodes. So, just enqueue them in chained call temporarily.
    if (isUpdateState) {
        SPDLOG_DEBUG("Enqueueing messages while updating state");
        auto msgsBatch = convertListToBatch(msgs, invokeHost);
        faabric::util::FullLock lock(chainedCallMsgsMx);
        for (int i = 0; i < msgsBatch->messages_size(); i++) {
            auto* msgPtr = msgsBatch->mutable_messages(i);
            chainedCallMsgs.push_back(
              std::make_unique<faabric::Message>(std::move(*msgPtr)));
        }
        lock.unlock();
        chainedWake.notify();
        return;
    }

    SPDLOG_DEBUG("Enqueueing message batch with size {} from host {}",
                 msgs.size(),
                 invokeHost);

    // This function is called by planner and other workers. Deadlocks happens
    // if lock(mx) is required. Our BatchQueue is thread-safe.

    [[maybe_unused]] int nMessages = msgs.size();
    auto current = faabric::util::getGlobalClock().epochMicros();
    auto currentMillis = faabric::util::getGlobalClock().epochMillis();
    auto endPoint = faabric::util::getSystemConfig().endpointHost;

    // Statistics the message enqueue count
    std::map<std::string, int> instancesCounter;

    // ModeFlux: requests for units we do not hold, by their owner.
    std::map<std::string, std::list<std::unique_ptr<faabric::Message>>>
      fluxForwards;
    // The rounds the units forwarded on a tombstone left in.
    std::set<uint64_t> forwardedRounds;
    // ModeFlux: requests queued here, per paridx and per unit of state.
    std::map<std::string, int> fluxParidxArrivals;
    std::map<std::string, int> fluxUnitArrivals;
    bool ownsUnits = decentralScheduler.fluxOwnsUnits();

    while (!msgs.empty()) {
        std::unique_ptr<faabric::Message> msgPtr = std::move(msgs.front());
        msgs.pop_front();
        faabric::Message& msg = *msgPtr;
        std::string userFuncPar = msg.user() + "_" + msg.function() + "_" +
                                  std::to_string(msg.parallelismid());

        // Queue time runs from the first worker a request reaches to when it
        // starts: one migrated, forwarded or rerouted on from another worker
        // keeps that first arrival, so its wait there and the hops count as
        // queueing. Dispatch time is the router's hop to that first worker.
        (*msg.mutable_metricrecorder())[FLUX_LOCAL_ENQUEUE_KEY] = current;
        if (!queuedOnWorker(msg)) {
            (*msg.mutable_metricrecorder())[WORKER_ENQUEUE_TIME_KEY] = current;
            msg.set_dispatchreceivetime(current);
        }

        if (scheduleMode == faabric::batch_scheduler::ModeFlux) {
            std::string unitKey =
              faabric::batch_scheduler::StateAwareScheduler::fluxUnitKey(msg);
            // Plain Pheromone keeps no owners: any worker runs any unit,
            // against its state in Redis.
            if (ownsUnits) {
                // Before admitMessageFlux: a unit mid-migration or already
                // gone must not be recreated here.
                if (divertMessageFlux(msgPtr,
                                      unitKey,
                                      fluxForwards,
                                      movedOut != nullptr ? &forwardedRounds
                                                          : nullptr)) {
                    continue;
                }
                std::string owner = admitMessageFlux(msg, userFuncPar, unitKey);
                if (!owner.empty()) {
                    countForward(msg);
                    fluxCounters.fwdOwner.fetch_add(1,
                                                    std::memory_order_relaxed);
                    fluxForwards[owner].push_back(std::move(msgPtr));
                    continue;
                }
            }
            fluxParidxArrivals[faabric::util::funcParToString(msg, false)]++;
            if (msg.messagetype() != 0) {
                fluxUnitArrivals[unitKey]++;
            }
        }

        instancesCounter[userFuncPar]++;
        msg.set_starttimestamp(currentMillis);
        msg.set_executedhost(endPoint);

        faabric::util::BatchQueueBase* targetQueue = nullptr;

        {
            faabric::util::SharedLock readLock(waitingQueuesMx);
            auto it = waitingQueues.find(userFuncPar);
            if (it != waitingQueues.end()) {
                targetQueue = it->second.get();
            }
        }
        if (targetQueue == nullptr) {
            faabric::util::FullLock writeLock(waitingQueuesMx);
            // ModeFlux serves the oldest input first, wherever its work waits.
            bool orderByInput =
              scheduleMode == faabric::batch_scheduler::ModeFlux;
            auto [iterator, inserted] = waitingQueues.emplace(
              userFuncPar,
              std::make_unique<faabric::util::BatchQueue>(
                userFuncPar, executeBatchsize, orderByInput));
            targetQueue = iterator->second.get();
        }

        // The queue it first waited in, like its queue time.
        if (!msg.metricrecorder().contains(WORKER_ENQUEUE_SIZE_KEY)) {
            int waitMsgs = targetQueue->getMessagesCount();
            (*msg.mutable_metricrecorder())[WORKER_ENQUEUE_SIZE_KEY] = waitMsgs;
        }

        // Thread Safe Queue Push
        targetQueue->addMessage(std::move(msgPtr));
    }

    // Update the instances runtime stats
    for (const auto& [instancesName, count] : instancesCounter) {
        runtimeStats.instanceAdd(instancesName, invokeHost, count);
    }
    countFluxArrivals(fluxParidxArrivals, fluxUnitArrivals, !locallyTriggered);

    // Something to dispatch in every queue that received requests.
    for (const auto& [userFuncPar, count] : instancesCounter) {
        markDispatchPending(userFuncPar);
    }

    for (auto& [host, forwardMsgs] : fluxForwards) {
        SPDLOG_DEBUG(
          "Flux forwards {} requests for units it does not hold to {}",
          forwardMsgs.size(),
          host);
        faabric::scheduler::getFunctionCallClient(host)->executeFunctionsBatch(
          std::move(forwardMsgs));
    }

    // The sender routed on stale owners: tell it where every unit that left
    // in the same rounds lives now, so that its next requests go straight
    // there rather than through here.
    if (movedOut != nullptr && !forwardedRounds.empty()) {
        faabric::util::SharedLock lock(fluxMigrationMx);
        for (const auto& [unitKey, move] : fluxMovedUnits) {
            auto roundIt = fluxMovedRound.find(unitKey);
            if (roundIt != fluxMovedRound.end() &&
                forwardedRounds.contains(roundIt->second)) {
                movedOut->push_back(move);
            }
        }
    }

    SPDLOG_DEBUG("Enqueued {} messages completed", nMessages);
}

void Scheduler::markDispatchPending(const std::string& userFuncPar)
{
    {
        std::lock_guard<std::mutex> lock(dispatchMx);
        dispatchPending.try_emplace(
          userFuncPar, faabric::util::getGlobalClock().epochMicros());
    }
    dispatchCv.notify_one();
}

void Scheduler::markAllDispatchPending()
{
    std::vector<std::string> nonEmpty;
    {
        faabric::util::SharedLock lock(waitingQueuesMx);
        for (const auto& [userFuncPar, queue] : waitingQueues) {
            if (queue->getMessagesCount() > 0) {
                nonEmpty.push_back(userFuncPar);
            }
        }
    }
    if (nonEmpty.empty()) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(dispatchMx);
        int64_t nowUs = faabric::util::getGlobalClock().epochMicros();
        for (const auto& userFuncPar : nonEmpty) {
            dispatchPending.try_emplace(userFuncPar, nowUs);
        }
    }
    dispatchCv.notify_all();
}

std::string Scheduler::pickDispatchQueue()
{
    using OrderKey = faabric::util::BatchQueue::OrderKey;
    bool byInput = scheduleMode == faabric::batch_scheduler::ModeFlux;

    std::string picked;
    OrderKey pickedHead{ INT64_MAX, INT64_MAX };
    int64_t pickedSince = INT64_MAX;
    faabric::util::SharedLock queuesLock(waitingQueuesMx);
    for (const auto& [userFuncPar, since] : dispatchPending) {
        if (dispatchActive.contains(userFuncPar)) {
            continue;
        }
        if (byInput) {
            // ModeFlux: the queue whose next request descends from the
            // oldest input goes first.
            auto it = waitingQueues.find(userFuncPar);
            OrderKey head = OrderKey{ INT64_MAX, INT64_MAX };
            if (it != waitingQueues.end()) {
                head = it->second->headKey().value_or(head);
            }
            if (picked.empty() || head < pickedHead) {
                picked = userFuncPar;
                pickedHead = head;
                pickedSince = since;
            }
        } else if (picked.empty() || since < pickedSince) {
            picked = userFuncPar;
            pickedSince = since;
        }
    }

    if (!picked.empty()) {
        dispatchPending.erase(picked);
        dispatchActive.insert(picked);
        // How long it waited, marked ready, for a dispatcher to pick it.
        int64_t waitedUs =
          faabric::util::getGlobalClock().epochMicros() - pickedSince;
        if (pickedSince != INT64_MAX && waitedUs >= 0) {
            fluxOverhead.pendingWaitUs.fetch_add(waitedUs,
                                                 std::memory_order_relaxed);
            fluxOverhead.pendingPicks.fetch_add(1, std::memory_order_relaxed);
        }
    }
    return picked;
}

void Scheduler::dispatchWorkerLoop()
{
    while (true) {
        std::string userFuncPar;
        {
            std::unique_lock<std::mutex> lock(dispatchMx);
            auto hasWork = [this]() {
                if (isUpdateState.load(std::memory_order_acquire)) {
                    return false;
                }
                for (const auto& [key, since] : dispatchPending) {
                    if (!dispatchActive.contains(key)) {
                        return true;
                    }
                }
                return false;
            };
            bool woken = dispatchCv.wait_for(
              lock, SAFETY_WAKE, [&] { return stopDispatcher || hasWork(); });
            if (stopDispatcher) {
                break;
            }
            if (!woken) {
                // Nothing for a while. In case an event was missed, look at
                // every queue once.
                lock.unlock();
                markAllDispatchPending();
                continue;
            }
            userFuncPar = pickDispatchQueue();
        }
        if (userFuncPar.empty()) {
            continue;
        }

        faabric::util::BatchQueue* queue = nullptr;
        {
            faabric::util::SharedLock lock(waitingQueuesMx);
            auto it = waitingQueues.find(userFuncPar);
            if (it != waitingQueues.end()) {
                queue = it->second.get();
            }
        }
        int64_t busyStartUs = faabric::util::getGlobalClock().epochMicros();
        bool moreNow =
          queue != nullptr && executeBatchForQueue(userFuncPar, *queue);
        fluxOverhead.dispatchBusyUs.fetch_add(
          faabric::util::getGlobalClock().epochMicros() - busyStartUs,
          std::memory_order_relaxed);

        {
            std::lock_guard<std::mutex> lock(dispatchMx);
            dispatchActive.erase(userFuncPar);
            if (moreNow) {
                dispatchPending.try_emplace(
                  userFuncPar, faabric::util::getGlobalClock().epochMicros());
            }
        }
        // It may have been marked again while we worked on it, and only now
        // can another dispatcher take it.
        dispatchCv.notify_one();
    }
}

bool Scheduler::executeBatchForQueue(const std::string& userFuncPar,
                                     util::BatchQueueBase& waitingQueue)
{
    if (isUpdateState.load(std::memory_order_acquire)) {
        return false;
    }

    auto userFuncParTuple = util::splitUserFuncPar(userFuncPar);

    std::string user = std::get<0>(userFuncParTuple);
    std::string func = std::get<1>(userFuncParTuple);
    std::string par = std::get<2>(userFuncParTuple);

    std::string funcStr = user + "/" + func + "/" + par;

    auto loopDeadlineMs =
      faabric::util::getGlobalClock().epochMillis() + batchCheckPeriod;

    // ModeFlux: every request in a stateful queue already carries its unit --
    // its paridx, plus its shard if partitioned -- and must run against that
    // unit: it is the one whose lock the batch holds, so it is the one a
    // migration waits for. Re-scheduling would re-shuffle a non-partitioned
    // request onto some other paridx, so only ask who owns its unit now.
    bool fluxStatefulQueue = false;
    if (scheduleMode == faabric::batch_scheduler::ModeFlux) {
        auto node = decentralScheduler.lookupNode(user + "_" + func);
        // Plain Pheromone holds no units: its stateful requests run where
        // they are.
        fluxStatefulQueue =
          decentralScheduler.fluxOwnsUnits() && node != nullptr &&
          node->type != faabric::batch_scheduler::NodeType::STATELESS;
    }

    // A re-plan reaches the workers one by one: a request routed by a worker
    // still on the old partition can reach one that has already moved on and
    // no longer holds its state. It runs here all the same, so a stateful
    // operator needs its state object, empty if it never had one -- which
    // should not happen, so say so.
    if (scheduleMode == faabric::batch_scheduler::ModeFaaSFlowAdaptive) {
        auto node = decentralScheduler.lookupNode(user + "_" + func);
        if (node != nullptr &&
            node->type != faabric::batch_scheduler::NodeType::STATELESS) {
            auto& stateServer = faabric::state::getGlobalState();
            int parIdx = std::stoi(par);
            if (!stateServer.hasFS(user, func, parIdx)) {
                // The update creates state under mx too; look again there.
                faabric::util::FullLock lock(mx);
                if (!stateServer.hasFS(user, func, parIdx)) {
                    SPDLOG_WARN("FaaSFlow: {}/{}/{} has no state on {}; a "
                                "request routed before the re-plan starts "
                                "it empty",
                                user,
                                func,
                                parIdx,
                                thisHost);
                    stateServer.createFS(
                      user,
                      func,
                      parIdx,
                      node->type == faabric::batch_scheduler::NodeType::
                                      PARTITIONED_STATEFUL);
                }
            }
        }
    }

    // Out of time with requests left: hand the queue back so the others get
    // a turn, and pick it up again straight after.
    bool outOfTime = false;
    while (waitingQueue.getMessagesCount() != 0) {

        if (faabric::util::getGlobalClock().epochMillis() >= loopDeadlineMs) {
            outOfTime = true;
            break;
        }

        // ModeFlux takes one of the operator's run slots before it takes any
        // requests, so that concurrent dispatchers cannot overshoot the cap
        // between checking it and dispatching. The slot is handed back when
        // the batch finishes (notifyExecutorFinished), or right here if no
        // batch ends up running.
        struct ParidxRunSlot
        {
            Scheduler* scheduler;
            const std::string& funcParStr;
            bool held = false;
            ~ParidxRunSlot()
            {
                // A slot handed back unused may be what a queue held back by
                // a shared cap (the worker's, or its operator's) waits for.
                if (held && scheduler->releaseParidxRunFlux(funcParStr)) {
                    scheduler->markAllDispatchPending();
                }
            }
        } runSlot{ this, funcStr };
        if (scheduleMode == faabric::batch_scheduler::ModeFlux) {
            if (!reserveParidxRunFlux(funcStr)) {
                break;
            }
            runSlot.held = true;
        } else if (!executorAvailable(funcStr)) {
            break;
        }

        if (isUpdateState.load(std::memory_order_acquire)) {
            break;
        }

        // Held until the batch has finished executing. The other modes hold
        // stateUpdateMx, which their central state update takes exclusively.
        // ModeFlux never does; what can pull state from under a batch there
        // is a migration of a unit it addresses, so it holds those units'
        // locks instead, taken per request below.
        faabric::util::SharedLockSet stateLocks;
        if (scheduleMode != faabric::batch_scheduler::ModeFlux) {
            stateLocks.push_back(
              std::make_unique<faabric::util::SharedLock>(stateUpdateMx));
            if (isUpdateState.load(std::memory_order_acquire)) {
                break;
            }
        }

        // Double check
        if (waitingQueue.getMessagesCount() == 0) {
            break;
        }

        std::vector<std::unique_ptr<faabric::Message>> msgVec;
        try {
            msgVec = waitingQueue.getMessages();
        } catch (...) {
            break;
        }

        if (msgVec.empty()) {
            break;
        }

        auto newReq = faabric::util::batchExecFactory();
        newReq->set_user(user);
        newReq->set_function(func);

        auto now = faabric::util::getGlobalClock().epochMicros();

        std::map<std::string, std::unique_ptr<faabric::util::SharedLock>>
          unitLocks;
        for (auto& src : msgVec) {
            std::string unitKey;
            std::string host;
            if (fluxStatefulQueue) {
                unitKey =
                  faabric::batch_scheduler::StateAwareScheduler::fluxUnitKey(
                    *src);
                // A unit held here runs here. It was admitted against Redis,
                // the authority on ownership; the routing cache is only a
                // cache, and a stale entry pointing elsewhere would bounce
                // the request between two workers that each think the other
                // holds it. Only a request whose unit is not held here --
                // left behind by a migration -- is routed on.
                bool heldHere = false;
                {
                    faabric::util::SharedLock lock(fluxKnownUnitsMx);
                    heldHere = fluxKnownUnits.contains(unitKey);
                }
                host = heldHere ? thisHost
                                : decentralScheduler.unitOwnerFlux(
                                    unitKey, routableHosts());
            } else if (scheduleMode == faabric::batch_scheduler::ModeFlux) {
                // A stateless request is only dispatched once it has a run
                // slot here, so nowhere could start it sooner: sending it on
                // would only add a hop. Where stateless work runs is decided
                // when it is routed, and by rebalancing.
                host = thisHost;
            } else {
                // Against a re-plan swapping the tables (updateStatesInfo),
                // which clears the operators map before refilling it: a
                // lookup in between throws and kills the dispatch thread.
                faabric::util::SharedLock routeLock(routeSwapMx);
                // A shuffled stateful request routed again would be dealt a
                // new paridx, and then run here on that paridx's executors
                // under this queue's cap -- which never binds them, so a
                // backlog grew executors without limit. It stays on the
                // paridx it has while that is held here.
                if (decentralScheduler.keepsLocalShuffledParidx(*src) ||
                    decentralScheduler.keepsLocalStatelessFaaSPR(*src)) {
                    src->set_isscheduledlocally(true);
                    host = thisHost;
                } else {
                    host =
                      decentralScheduler.scheduleMessage(routableHosts(), *src);
                    // Routed here again but onto another paridx -- a re-plan
                    // moved its key to another unit held here: it would run
                    // on that paridx's executors under this queue's cap,
                    // which never binds them (claimExecutor takes the
                    // message's pool), and a backlog grew executors without
                    // limit. It goes into that paridx's own queue instead,
                    // routed like any request set off here.
                    if (host == thisHost && executorPoolKey(*src) != funcStr) {
                        host.clear();
                    }
                }
            }
            if (host != thisHost) {
                if (fluxStatefulQueue) {
                    countForward(*src);
                    fluxCounters.rerouted.fetch_add(1,
                                                    std::memory_order_relaxed);
                }
                {
                    faabric::util::FullLock lock(chainedCallMsgsMx);
                    chainedCallMsgs.push_back(std::move(src));
                }
                chainedWake.notify();
                continue;
            }

            // A unit being migrated must not run: leave the request to the
            // migration instead of executing it against state that is leaving.
            if (fluxStatefulQueue &&
                !lockUnitForDispatchFlux(unitKey, unitLocks)) {
                returnUndispatchableFlux(std::move(src), unitKey);
                continue;
            }

            auto* message = newReq->add_messages();
            message->Swap(src.get());

            auto* metrics = message->mutable_metricrecorder();
            int workerQueueTime = now - (*metrics)[WORKER_ENQUEUE_TIME_KEY];
            message->set_workerqueuewaittime(workerQueueTime);
            metrics->erase(WORKER_ENQUEUE_TIME_KEY);
            // What tells whether this worker is busy (rollFluxCapacity): the
            // wait here only, not what a request moved here waited before.
            auto localIt = metrics->find(FLUX_LOCAL_ENQUEUE_KEY);
            if (localIt != metrics->end()) {
                fluxQueueWaitSumUs.fetch_add(
                  std::max<int64_t>(0, now - localIt->second),
                  std::memory_order_relaxed);
                fluxQueueWaitCount.fetch_add(1, std::memory_order_relaxed);
                metrics->erase(localIt);
            }
            // Pheromone: it got an executor here in time.
            metrics->erase(faabric::batch_scheduler::PHEROMONE_DEFER_KEY);
        }

        if (newReq->messages_size() != 0) {
            faabric::Message& localMsg = newReq->mutable_messages()->at(0);
            auto timeFlag1 = faabric::util::getGlobalClock().epochMicros();

            std::shared_ptr<faabric::executor::Executor> e =
              claimExecutor(localMsg);

            auto timeFlag2 = faabric::util::getGlobalClock().epochMicros();
            int elapsed = static_cast<int>(timeFlag2 - timeFlag1);
            for (int i = 0; i < newReq->messages_size(); i++) {
                newReq->mutable_messages()->at(i).set_executorpreparetime(
                  elapsed);
            }

            SPDLOG_DEBUG("Claimed executor {} for {} with message size {}",
                         e->id,
                         userFuncPar,
                         newReq->messages_size());

            for (auto& [unitKey, unitLock] : unitLocks) {
                stateLocks.push_back(std::move(unitLock));
            }
            // The running batch owns the run slot from here.
            runSlot.held = false;
            int64_t dispatchUs = faabric::util::getGlobalClock().epochMicros();
            for (int i = 0; i < newReq->messages_size(); i++) {
                newReq->mutable_messages()->at(i).set_workerdispatchtime(
                  dispatchUs);
            }
            fluxOverhead.dispatchedBatches.fetch_add(1,
                                                     std::memory_order_relaxed);
            e->executeBatchTasks(newReq, std::move(stateLocks));
            // if (!runningThreads.contains(threadClockId)) {
            //     faabric::util::FullLock cpuLock(cpuRecordMx);
            //     runningThreads.emplace(threadClockId);
            // }
        }
        // Otherwise nothing runs, and the locks go with this iteration.
    }

    try {
        if (waitingQueue.getMessagesCount() == 0) {
            waitingQueue.resetLastTime();
        }
    } catch (...) {
    }

    return outOfTime && waitingQueue.getMessagesCount() > 0;
}

void Scheduler::enqueueChainedCalls(
  std::vector<std::unique_ptr<faabric::Message>> msgs)
{
    SPDLOG_DEBUG("Enqueueing chained calls for {} messages", msgs.size());
    faabric::util::FullLock lock(chainedCallMsgsMx);

    auto currentTime = faabric::util::getGlobalClock().epochMicros();
    for (auto& msg : msgs) {
        if (msg) {
            msg->set_plannerqueuetime(currentTime);
            chainedCallMsgs.emplace_back(std::move(msg));
        }
    }
    msgs.clear();
    lock.unlock();
    chainedWake.notify();
    SPDLOG_DEBUG("Enqueueing chained calls finished");
}

namespace {
// What the planner never reads of an operator's result: its input and
// output, the metric map kept on the way, and the strings only an invocation
// from outside needs. Timings, ids and hosts stay.
void slimResult(faabric::Message& msg)
{
    msg.clear_inputdata();
    msg.clear_outputdata();
    msg.clear_metricrecorder();
    msg.clear_cmdline();
    msg.clear_snapshotkey();
    msg.clear_resultkey();
    msg.clear_statuskey();
    msg.clear_pythonuser();
    msg.clear_pythonfunction();
    msg.clear_pythonentry();
}
}

void Scheduler::setMessageResults()
{
    auto nowUs = []() { return faabric::util::getGlobalClock().epochMicros(); };
    while (!stopBatchTimer) {
        // Woken when a batch starts, and again only if it fills up.
        resultsWake.wait(SAFETY_WAKE);

        if (stopBatchTimer) {
            break;
        }

        // Hold the batch open until it is full or its first result has
        // waited out the linger; results that finish meanwhile join it.
        size_t maxResults = static_cast<size_t>(
          std::max(1, resultBatchMax.load(std::memory_order_relaxed)));
        while (!stopBatchTimer) {
            int64_t waitUs = 0;
            {
                faabric::util::SharedLock lock(setResultMsgsMx);
                if (setResultMsgs.empty() ||
                    setResultMsgs.size() >= maxResults) {
                    break;
                }
                waitUs = setResultFirstAtUs +
                         resultBatchLingerUs.load(std::memory_order_relaxed) -
                         nowUs();
            }
            if (waitUs <= 0) {
                break;
            }
            resultsWake.wait(std::chrono::microseconds(waitUs));
        }

        std::vector<std::unique_ptr<faabric::Message>> tempSetResultMsgs;
        {
            faabric::util::FullLock lock(setResultMsgsMx);
            tempSetResultMsgs = std::move(setResultMsgs);
            setResultMsgs.clear();
        }
        if (tempSetResultMsgs.empty()) {
            continue;
        }

        // What piled up while a report was in flight may be more than one
        // batch holds: it goes as several.
        auto& plannerCli = faabric::planner::getPlannerClient();
        for (size_t start = 0; start < tempSetResultMsgs.size();
             start += maxResults) {
            size_t end = std::min(tempSetResultMsgs.size(), start + maxResults);
            auto req = faabric::util::batchExecFactory("FAASM", "Func", 0);
            for (size_t i = start; i < end; i++) {
                *req->add_messages() = std::move(*tempSetResultMsgs[i]);
            }
            SPDLOG_DEBUG("Set result batch size: {}", req->messages_size());
            plannerCli.setMessageResultBatch(req);
        }
    }
}

void Scheduler::enqueueSetResults(
  std::shared_ptr<faabric::BatchExecuteRequest> req)
{
    SPDLOG_DEBUG("Enqueueing set results for {} messages",
                 req->messages_size());

    bool slim = resultSlim.load(std::memory_order_relaxed);
    // Whether the batch's operator belongs to the registered application:
    // a batch is one function, so looked up once.
    std::string slimUserFunc;
    bool slimIt = false;
    std::vector<std::unique_ptr<faabric::Message>> results;
    results.reserve(req->messages_size());
    for (int i = 0; i < req->messages_size(); i++) {
        faabric::Message& msg = req->mutable_messages()->at(i);
        int workerExecuteTime =
          msg.workerexecuteend() - msg.workerexecutestart();
        std::string userFuncPar = faabric::util::getUserFuncPar(msg);

        // If the message doesn't have the worker enqueue size record, we set it
        // to 1 to avoid affecting the update of runtime stats.
        int waitMsgSize = 1;
        if (msg.metricrecorder().contains(WORKER_ENQUEUE_SIZE_KEY)) {
            waitMsgSize = static_cast<int>(
              msg.metricrecorder().at(WORKER_ENQUEUE_SIZE_KEY));
        }
        int queueWaitTime = msg.workerqueuewaittime();

        runtimeStats.updateInstanceExecutionMetrics(
          userFuncPar, queueWaitTime, waitMsgSize, workerExecuteTime);

        auto result = std::make_unique<faabric::Message>(msg);
        if (slim) {
            // Only an operator's result: what is invoked from outside is
            // waited for, output and all.
            std::string userFunc = msg.user() + "_" + msg.function();
            if (userFunc != slimUserFunc) {
                slimUserFunc = userFunc;
                slimIt = decentralScheduler.lookupNode(userFunc) != nullptr;
            }
            if (slimIt) {
                slimResult(*result);
            }
        }
        results.push_back(std::move(result));
    }

    bool wake = false;
    {
        faabric::util::FullLock lock(setResultMsgsMx);
        bool starts = setResultMsgs.empty();
        if (starts) {
            setResultFirstAtUs = faabric::util::getGlobalClock().epochMicros();
        }
        for (auto& result : results) {
            setResultMsgs.push_back(std::move(result));
        }
        // The sender sleeps through a batch's linger: it needs waking only
        // to start one, or to send one that is full.
        size_t maxResults = static_cast<size_t>(
          std::max(1, resultBatchMax.load(std::memory_order_relaxed)));
        wake = starts || setResultMsgs.size() >= maxResults;
    }
    if (wake) {
        resultsWake.notify();
    }
    SPDLOG_DEBUG("Enqueueing set results finished");
}

// void Scheduler::batchTimerCheck()
// {
//     while (!stopBatchTimer) {
//         std::this_thread::sleep_for(
//           std::chrono::milliseconds(batchCheckPeriod));

//         if (stopBatchTimer) {
//             break;
//         }

//         if (isUpdateState.load(std::memory_order_acquire)) {
//             continue;
//         }
//         faabric::util::SharedLock lock(mx);
//         if (isUpdateState.load(std::memory_order_acquire)) {
//             continue;
//         }

//         for (auto& [userFuncPar, waitingBatch] : waitingQueues) {
//             if (waitingBatch->getMessagesCount() == 0) {
//                 continue;
//             }

//             if (waitingBatch->getMessagesCount() >= executeBatchsize ||
//                 waitingBatch->getTimeInterval() >= batchInterval) {
//                 for (int i = 0; i < 2; ++i) {
//                     readyDispatchQueue.enqueue(userFuncPar);
//                 }
//                 waitingBatch->resetLastTime();
//             }
//         }
//     }
// }

void Scheduler::enqueueSchedMsgs(
  std::vector<std::string> hosts,
  std::vector<std::unique_ptr<faabric::Message>> msgs)
{
    auto currentTime = faabric::util::getGlobalClock().epochMicros();
    faabric::util::FullLock lock(scheduledMsgsMapMx);
    for (int i = 0; i < msgs.size(); i++) {
        auto msg = std::move(msgs[i]);
        auto host = hosts[i];
        // A request rerouted out of a worker queue keeps the times of its
        // first route; what came after is its queue time.
        if (!queuedOnWorker(*msg)) {
            msg->set_plannerpoptime(currentTime);
        }
        scheduledMsgsMap[host].push_back(std::move(msg));
    }
}

void Scheduler::dispatchChainedMsgs()
{
    // The sends to other hosts, side by side, on threads kept for it.
    faabric::util::ParallelRunner senders;
    // With a linger: routed requests for other workers held back, and since
    // when the oldest of them has been. A flush restarts this thread, which
    // drops them.
    std::map<std::string, std::list<std::unique_ptr<faabric::Message>>>
      heldRemote;
    int64_t heldSinceUs = 0;
    while (!stopThreadTimer) {
        // Route chained calls as soon as there are some; whatever arrives
        // while a round is being routed and sent goes with the next one.
        // Held requests wake it when their linger is up.
        if (heldRemote.empty()) {
            chainedWake.wait(SAFETY_WAKE);
        } else {
            int64_t waitUs =
              heldSinceUs +
              chainedBatchLingerUs.load(std::memory_order_relaxed) -
              faabric::util::getGlobalClock().epochMicros();
            // Not below 200 us, so that a re-plan pausing the routing does
            // not turn this into a spin.
            chainedWake.wait(
              std::chrono::microseconds(std::max<int64_t>(waitUs, 200)));
        }

        if (stopThreadTimer) {
            break;
        }

        if (isUpdateState.load(std::memory_order_acquire)) {
            continue;
        }

        /***
         * CPU usage recording
         ***/
        // faabric::util::FullLock cpuLock(cpuRecordMx);
        // auto nowWall = std::chrono::steady_clock::now();
        // if (nowWall - cpuRecordStart >= cpuRecordWindow) {
        //     const auto wallNs =
        //       std::chrono::duration_cast<std::chrono::nanoseconds>(
        //         nowWall - cpuRecordStart)
        //         .count();
        //     long long totalDeltaNs = 0;

        //     for (const auto& [clk, startNs] : threadClockStartMap) {
        //         const int64_t endNs = faabric::util::getCpuTimeNano(clk);
        //         if (endNs >= 0 && startNs >= 0 && endNs >= startNs) {
        //             const int64_t deltaNs = endNs - startNs;
        //             totalDeltaNs += deltaNs;
        //         }
        //     }

        //     if (wallNs > 0 && totalDeltaNs > 0) {
        //         const double cpuExecutePct =
        //           100.0 * (double)totalDeltaNs / (double)wallNs;
        //         const int64_t cpuScheduleNs =
        //           cpuScheduleTime.exchange(0, std::memory_order_acq_rel);
        //         const double cpuSchedulePct =
        //           100.0 * (double)cpuScheduleNs / (double)wallNs;

        //         SPDLOG_DEBUG(
        //           "CPU execute percentage: {:.2f}%, CPU schedule percentage:
        //           "
        //           "{:.2f}%",
        //           cpuExecutePct,
        //           cpuSchedulePct);

        //         cpuRecordHistory.emplace(
        //           std::make_tuple(cpuExecutePct, cpuSchedulePct));
        //         while (cpuRecordHistory.size() > historyCap) {
        //             cpuRecordHistory.pop();
        //         }
        //     }
        //     threadClockStartMap.clear();

        //     for (const clockid_t clk : runningThreads) {
        //         const int64_t nowNs = faabric::util::getCpuTimeNano(clk);
        //         if (nowNs >= 0) {
        //             threadClockStartMap.emplace(clk, nowNs);
        //         }
        //     }
        //     cpuRecordStart = nowWall;
        // }
        // cpuLock.unlock();
        /***
         * End of CPU usage recording
         ***/

        // if scheduleMode is 7 (centralized faasflow), we need to transfer the
        // chained calls to planner
        if (scheduleMode == 7) {
            auto& plannerCli = faabric::planner::getPlannerClient();

            faabric::util::FullLock chainedCallLock(chainedCallMsgsMx);
            if (chainedCallMsgs.empty()) {
                chainedCallLock.unlock();
                continue;
            }
            auto req = faabric::util::batchExecFactory("FAASM", "Func", 0);
            auto currentTime = faabric::util::getGlobalClock().epochMicros();
            for (auto& msg : chainedCallMsgs) {
                if (!queuedOnWorker(*msg)) {
                    msg->set_plannerdispatchtime(currentTime);
                }
                auto* message = req->add_messages();
                *message = std::move(*msg);
            }
            SPDLOG_DEBUG("Chaining call batch size: {}", req->messages_size());
            plannerCli.enqueueFunctions(req);
            chainedCallMsgs.clear();
            SPDLOG_DEBUG("Chaining call batch completed");
            continue;
        }

        // faabric::util::FullLock mxlock(mx);
        // Otherwise, decentralized scheduler is used, we schedule the chained
        // MAP<UserFuncPar, <Host, Count>>
        std::map<std::string, std::map<std::string, int>> chainedCallsCounter;
        std::vector<std::unique_ptr<faabric::Message>> localChainedCallMsgs;
        {
            faabric::util::FullLock chainedCallLock(chainedCallMsgsMx);
            if (!chainedCallMsgs.empty()) {
                localChainedCallMsgs = std::move(chainedCallMsgs);
                chainedCallMsgs.clear(); // just in case
            }
        }
        if (!localChainedCallMsgs.empty()) {
            // Schedule the chained calls
            // auto start = faabric::util::getCpuTimeNano();
            // Routing only, in CPU and in wall time: what the scheduling
            // decisions cost.
            // Against a re-plan swapping the tables (updateStatesInfo).
            faabric::util::SharedLock routeLock(routeSwapMx);
            auto routable = routableHosts();
            int64_t routingStartNs = faabric::util::getCpuTimeNano();
            auto routingWallStart = faabric::util::startTimer();
            auto hosts = decentralScheduler.scheduleMessagesBatch(
              routable, localChainedCallMsgs);
            routeLock.unlock();
            int64_t routingWallNs =
              faabric::util::getTimeDiffNanos(routingWallStart);
            int64_t routingEndNs = faabric::util::getCpuTimeNano();
            if (routingStartNs >= 0 && routingEndNs >= routingStartNs) {
                fluxOverhead.routingCpuNs.fetch_add(
                  routingEndNs - routingStartNs, std::memory_order_relaxed);
                fluxOverhead.routingWallNs.fetch_add(routingWallNs,
                                                     std::memory_order_relaxed);
                fluxOverhead.routedRequests.fetch_add(
                  static_cast<int64_t>(localChainedCallMsgs.size()),
                  std::memory_order_relaxed);
            }
            // auto end = faabric::util::getCpuTimeNano();
            // if (start > 0 && end >= start) {
            //     cpuScheduleTime.fetch_add(end - start,
            //                               std::memory_order_relaxed);
            // }

            // Statistics the chained calls
            int64_t spilled = 0;
            for (int i = 0; i < localChainedCallMsgs.size(); i++) {
                auto msg = localChainedCallMsgs[i].get();
                std::string userFuncPar = faabric::util::getUserFuncPar(*msg);
                chainedCallsCounter[userFuncPar][hosts[i]]++;
                // A stateless request could have run here: it went elsewhere
                // only because this worker was short.
                if (msg->messagetype() == 0 && hosts[i] != thisHost) {
                    spilled++;
                }
            }
            fluxCounters.spilled.fetch_add(spilled, std::memory_order_relaxed);
            enqueueSchedMsgs(hosts, std::move(localChainedCallMsgs));
        }

        for (auto& [instancesName, hostCounter] : chainedCallsCounter) {
            for (auto& [host, count] : hostCounter) {
                runtimeStats.instanceGenerate(instancesName, host, count);
            }
        }

        faabric::util::FullLock lock(scheduledMsgsMapMx);
        if (scheduledMsgsMap.empty() && heldRemote.empty()) {
            lock.unlock();
            continue;
        }

        // Create a local filtered copy of scheduledRequestsMap
        auto currentTime = faabric::util::getGlobalClock().epochMicros();
        std::map<std::string, std::list<std::unique_ptr<faabric::Message>>>
          msgsCallMap;
        for (auto& [hostIp, msgsList] : scheduledMsgsMap) {
            if (msgsList.empty()) {
                continue;
            }
            for (auto& msg : msgsList) {
                if (!queuedOnWorker(*msg)) {
                    msg->set_plannerdispatchtime(currentTime);
                }
            }
            msgsCallMap[hostIp] = std::move(msgsList);
        }
        scheduledMsgsMap.clear();
        lock.unlock();

        // Chained calls set off here and kept here go straight into a batch:
        // their work, for a stateless callee, is in its caller's chain work
        // already.
        auto localIt = msgsCallMap.find(thisHost);
        if (localIt != msgsCallMap.end()) {
            enqueueMessageBatch(std::move(localIt->second), thisHost, true);
            msgsCallMap.erase(localIt);
        }
        // With a linger, the rest wait to go with more: until the oldest has
        // waited it out, or one worker's share is full.
        int lingerUs = chainedBatchLingerUs.load(std::memory_order_relaxed);
        if (lingerUs > 0 || !heldRemote.empty()) {
            int64_t nowUs = faabric::util::getGlobalClock().epochMicros();
            if (heldRemote.empty() && !msgsCallMap.empty()) {
                heldSinceUs = nowUs;
            }
            size_t maxRequests = static_cast<size_t>(
              std::max(1, chainedBatchMax.load(std::memory_order_relaxed)));
            bool full = false;
            for (auto& [hostIp, msgs] : msgsCallMap) {
                auto& held = heldRemote[hostIp];
                held.splice(held.end(), msgs);
                full = full || held.size() >= maxRequests;
            }
            msgsCallMap.clear();
            if (!full && nowUs - heldSinceUs < lingerUs) {
                continue;
            }
            msgsCallMap = std::move(heldRemote);
            heldRemote.clear();
        }
        // The rest go to their hosts, every mode alike: synchronously, each
        // reply carrying the receiver's room (ModeFlux keeps it, the others
        // ignore it). The hosts side by side, the last on this thread.
        bool keepRoom = scheduleMode == faabric::batch_scheduler::ModeFlux &&
                        decentralScheduler.fluxOwnsUnits();
        auto sendTo = [this, keepRoom](
                        const std::string& hostIp,
                        std::list<std::unique_ptr<faabric::Message>> msgs) {
            try {
                auto room = faabric::scheduler::getFunctionCallClient(hostIp)
                              ->executeFunctionsBatchSync(std::move(msgs));
                if (keepRoom) {
                    decentralScheduler.noteFluxRoom(hostIp, room);
                }
            } catch (const std::exception& e) {
                SPDLOG_ERROR("Could not send chained calls to {}: {}",
                             hostIp,
                             e.what());
            }
        };
        if (!msgsCallMap.empty()) {
            std::vector<std::function<void()>> sends;
            sends.reserve(msgsCallMap.size());
            int64_t sentRequests = 0;
            for (const auto& [hostIp, msgs] : msgsCallMap) {
                sentRequests += static_cast<int64_t>(msgs.size());
            }
            fluxOverhead.chainedSends.fetch_add(
              static_cast<int64_t>(msgsCallMap.size()),
              std::memory_order_relaxed);
            fluxOverhead.chainedSentRequests.fetch_add(
              sentRequests, std::memory_order_relaxed);
            for (auto it = msgsCallMap.begin(); it != msgsCallMap.end(); ++it) {
                sends.emplace_back([&sendTo, it]() {
                    sendTo(it->first, std::move(it->second));
                });
            }
            senders.run(sends);
        }
    }
}

void Scheduler::resetParameter(std::string key, int32_t value)
{
    faabric::util::FullLock lock(mx);
    if (key == "max_executors") {
        maxExecutors = value;
        SPDLOG_INFO("Reset maxExecutors parameter to : {}", maxExecutors);
    } else if (key == "planner_call_interval") {
        plannerCallInterval = value;
        SPDLOG_INFO("Reset plannerCallInterval parameter to : {}",
                    plannerCallInterval);
    } else if (key == "batch_size") {
        executeBatchsize = value;
        for (auto& [userFuncPar, waitingBatch] : waitingQueues) {
            waitingBatch->resetBatchSize(executeBatchsize);
        }
        SPDLOG_INFO("Reset executeBatchsize parameter to : {}",
                    executeBatchsize);
    } else if (key == "schedule_mode") {
        // Pheromone runs as ModeFlux; see ModePheromone.
        decentralScheduler.setScheduleMode(value);
        bool pheromone = value == faabric::batch_scheduler::ModePheromone;
        scheduleMode = pheromone ? faabric::batch_scheduler::ModeFlux : value;
        applyPheromoneStateAccess();
        SPDLOG_INFO("Reset schedule_mode parameter to : {}", value);
    } else if (key == "pheromone_local_state") {
        // Pheromone (schedule_mode 13), a baseline: 1 gives it Flux's state
        // -- owners, state held locally, rebalancing -- and leaves it only
        // its routing of stateless requests. 0 (default): state in Redis.
        decentralScheduler.setPheromoneLocalState(value != 0);
        applyPheromoneStateAccess();
        SPDLOG_INFO("Reset pheromone_local_state parameter to : {}", value);
    } else if (key == "pheromone_forward_delay_ms") {
        pheromoneForwardDelayMs = std::max(0, value);
        SPDLOG_INFO("Pheromone forwards requests waiting {} ms",
                    pheromoneForwardDelayMs.load());
    } else if (key == "dispatch_period") {
        dispatchPeriod = value;
        SPDLOG_INFO("Reset dispatchPeriod parameter to : {}", dispatchPeriod);
    } else if (key == "batch_check_period") {
        batchCheckPeriod = value;
        SPDLOG_INFO("Reset batchCheckPeriod parameter to : {}",
                    batchCheckPeriod);
    } else if (key == "parallel_dispatch") {
        if (value == 1) {
            parallelDispatch = true;
        } else {
            parallelDispatch = false;
        }
    } else if (key == "runtime_reconfig") {
        decentralScheduler.setRuntimeReconfig(value == 1);
    } else if (key == "flux_local_queue_limit" ||
               key == "flux_offload_margin") {
        // Stateless routing is by expected wait now; see Planner.
        SPDLOG_WARN("{} is no longer used by ModeFlux; ignored", key);
    } else if (key == "flux_partition_shards") {
        decentralScheduler.setFluxPartitionShards(value);
        SPDLOG_INFO("Reset flux_partition_shards parameter to : {}", value);
    } else if (key == "flux_rebalance_period") {
        fluxRebalancePeriod = value;
        SPDLOG_INFO("Reset flux_rebalance_period parameter to : {}", value);
    } else if (key == "flux_disable") {
        int kept = decentralScheduler.setFluxDisable(value);
        if (kept != value) {
            SPDLOG_WARN("flux_disable {}: bits {} are no mechanism; ignored",
                        value,
                        value & ~kept);
        }
        SPDLOG_INFO("Reset flux_disable parameter to : {}", kept);
    } else if (key == "flux_merge") {
        // ModeFlux: the planner's (see Planner::resetParameter); a worker
        // only carries out the merges it is advised.
        SPDLOG_INFO("Reset flux_merge parameter to : {}", value);
    } else if (key == "flux_advice_spare_targets") {
        // ModeFlux: the planner's (see Planner::resetParameter); nothing for
        // a worker to do.
        SPDLOG_INFO("Reset flux_advice_spare_targets parameter to : {}",
                    value);
    } else if (key == "flux_static_placement") {
        decentralScheduler.setFluxStaticPlacement(value);
        SPDLOG_INFO("Reset flux_static_placement parameter to : {}", value);
    } else if (key == "flux_migrate_cooldown") {
        // State moves are paced by their cost now (ski rental), not a timer.
        SPDLOG_WARN("{} is no longer used by ModeFlux; ignored", key);
    } else if (key == "flux_migrate_requests") {
        fluxMigrateRequests = value;
        SPDLOG_INFO("Reset flux_migrate_requests parameter to : {}", value);
    } else if (key == "flux_worker_slots") {
        fluxWorkerSlots = value;
        SPDLOG_INFO("Reset flux_worker_slots parameter to : {}", value);
    } else if (key == "flux_capacity_busy_periods") {
        // ModeFlux: over how many of its last busy periods a worker averages
        // what it ran to take as its capacity. Default 10; 1 is the last
        // busy period alone.
        fluxCapacityBusyPeriods.store(std::max(1, value),
                                      std::memory_order_relaxed);
        SPDLOG_INFO("Reset flux_capacity_busy_periods parameter to : {}",
                    value);
    } else if (key == "flux_capacity_recover_periods") {
        // ModeFlux: after how many periods in a row not busy a worker's
        // capacity reading starts moving back towards its executor cap,
        // halfway each period. Default 3; 0 keeps a reading until the next
        // busy period.
        fluxCapacityRecoverPeriods.store(std::max(0, value),
                                         std::memory_order_relaxed);
        SPDLOG_INFO("Reset flux_capacity_recover_periods parameter to : {}",
                    value);
    } else if (key == "flux_admit_wait_ms" || key == "flux_busy_wait_ms") {
        // ModeFlux: the admission window (ms). Routing sends a worker only
        // what it would start within it; a worker whose requests waited
        // longer on average over a period is busy: it sheds at least what
        // is queued on it (excessWorkUsFlux), takes no merge, and, if
        // saturated too, what it ran is its capacity. Default 20.
        // flux_busy_wait_ms is the old name.
        fluxBusyWaitMs.store(std::max(1, value), std::memory_order_relaxed);
        decentralScheduler.setFluxAdmitWaitMs(value);
        SPDLOG_INFO("Reset {} parameter to : {}", key, value);
    } else if (key == "flux_saturated_occupancy_pct") {
        // ModeFlux: the share (%) of its executor cap a busy worker must
        // have held over a period for what it ran to count as its capacity.
        // Default 70; 0 measures every busy period.
        fluxSaturatedOccupancyPct.store(std::clamp(value, 0, 100),
                                        std::memory_order_relaxed);
        SPDLOG_INFO("Reset flux_saturated_occupancy_pct parameter to : {}",
                    value);
    } else if (key == "flux_worker_executors") {
        // ModeFlux: the most batches a worker runs at once, over all its
        // queues. 0 (default): no cap beyond max_executors per paridx.
        fluxWorkerExecutors.store(std::max(0, value),
                                  std::memory_order_relaxed);
        SPDLOG_INFO("Reset flux_worker_executors parameter to : {}", value);
    } else if (key == "light_reset") {
        // Any mode: executors restore their module in place after a batch
        // instead of re-instantiating it. 0 (default) keeps the full reset.
        faabric::executor::setLightReset(value != 0);
        SPDLOG_INFO("Reset light_reset parameter to : {}", value);
    } else if (key == "result_batch_linger_us") {
        // Any mode: how long a batch of results waits for more before it
        // goes to the planner. Default 10000; 0 sends at once.
        resultBatchLingerUs.store(std::max(0, value),
                                  std::memory_order_relaxed);
        SPDLOG_INFO("Reset result_batch_linger_us parameter to : {}", value);
    } else if (key == "result_batch_max") {
        // Any mode: the most results in one batch. Default 1024.
        resultBatchMax.store(std::max(1, value), std::memory_order_relaxed);
        resultsWake.notify();
        SPDLOG_INFO("Reset result_batch_max parameter to : {}", value);
    } else if (key == "result_slim") {
        // Any mode: operators' results go without what the planner never
        // reads. Default 1.
        resultSlim.store(value != 0, std::memory_order_relaxed);
        SPDLOG_INFO("Reset result_slim parameter to : {}", value);
    } else if (key == "chained_batch_linger_us") {
        // Any mode: how long routed chained requests for other workers wait
        // for more before they go. 0 (default): at once.
        chainedBatchLingerUs.store(std::max(0, value),
                                   std::memory_order_relaxed);
        chainedWake.notify();
        SPDLOG_INFO("Reset chained_batch_linger_us parameter to : {}", value);
    } else if (key == "chained_batch_max") {
        // Any mode: the most chained requests for one worker they wait for.
        // Default 1024.
        chainedBatchMax.store(std::max(1, value), std::memory_order_relaxed);
        chainedWake.notify();
        SPDLOG_INFO("Reset chained_batch_max parameter to : {}", value);
    } else if (key == "alpha") {
        double newAlpha = value / 1000.0;
        SPDLOG_INFO("Alpha is set to {}", newAlpha);
        decentralScheduler.setAlpha(newAlpha);
    } else if (key == "persistent_lock") {
        faabric::state::getGlobalState().resetPersistentLockState();
        faabric::state::getGlobalState().persistentLock = (value == 1);
        SPDLOG_INFO("Persistent lock: {}", value == 1 ? "ON" : "OFF");
    } else if (key == "access_state_remote") {
        faabric::state::getGlobalState().accessRemote = (value == 1);
        SPDLOG_INFO("Access state remote: {}", value == 1 ? "ON" : "OFF");
    } else {
        throw std::runtime_error(
          fmt::format("Unrecognized parameter key: {}", key));
    }
}

void Scheduler::clearRecordedMessages()
{
    faabric::util::FullLock lock(mx);
    recordedMessages.clear();
}

std::vector<faabric::Message> Scheduler::getRecordedMessages()
{
    faabric::util::SharedLock lock(mx);
    return recordedMessages;
}

bool Scheduler::executorAvailable(const std::string& funcStr)
{
    // ModeFlux has no planner-derived replica budget: nothing pins operators
    // to workers, so there is no weight distribution to split one out of.
    // maxExecutors is applied per operator instead -- funcStr is
    // user/func/parIdx, and every paridx of it here counts -- so each
    // operator scales on demand up to the same ceiling and no operator can
    // hold another one's queue shut by filling a worker-wide budget. The
    // executors themselves come from the operator's shared pool, so the cap
    // counts running batches, not pool size. The reaper hands back whatever
    // sits idle past BOUND_TIMEOUT.
    if (scheduleMode == faabric::batch_scheduler::ModeFlux) {
        std::lock_guard<std::mutex> lock(fluxParidxRunMx);
        auto it = fluxOperatorRunning.find(fluxOperatorOf(funcStr));
        return it == fluxOperatorRunning.end() || it->second < maxExecutors;
    }

    // Other modes keep a pool per paridx, and funcStr is its key.
    int currentExecutorsSize = 0;
    bool foundAvailable = false;
    auto pool = getExecutorPool(funcStr, false);
    if (pool != nullptr) {
        std::lock_guard<std::mutex> lock(pool->mx);
        currentExecutorsSize = static_cast<int>(pool->all.size());
        foundAvailable = !pool->idle.empty();
    }

    if (foundAvailable) {
        return true;
    }

    int maxReplicas = 1;
    {
        faabric::util::SharedLock replicasLock(maxReplicasMx);
        auto replicasIt = maxReplicasMap.find(funcStr);
        if (replicasIt != maxReplicasMap.end()) {
            maxReplicas = replicasIt->second;
        }
    }

    if (currentExecutorsSize < maxReplicas) {
        return true;
    } else {
        return false;
    }
}

void Scheduler::notifyExecutorStart()
{
    int current = runningExecutors.fetch_add(1, std::memory_order_relaxed) + 1;
    int64_t now = std::chrono::duration_cast<std::chrono::seconds>(
                    std::chrono::steady_clock::now().time_since_epoch())
                    .count();

    int64_t window = currentWindowSec.load(std::memory_order_acquire);

    if (now > window) {
        if (currentWindowSec.compare_exchange_strong(window, now)) {
            long long oldSum =
              currentSecondSum.exchange(0, std::memory_order_relaxed);
            long long oldCount =
              currentSecondCount.exchange(0, std::memory_order_relaxed);

            if (oldCount > 0) {
                lastSecondAverage.store(static_cast<double>(oldSum) / oldCount,
                                        std::memory_order_relaxed);
            } else {
                lastSecondAverage.store(current, std::memory_order_relaxed);
            }
        }
    }

    currentSecondSum.fetch_add(current, std::memory_order_relaxed);
    currentSecondCount.fetch_add(1, std::memory_order_relaxed);
}

void Scheduler::notifyExecutorFinished(const faabric::Message& msg)
{
    // The batch held one of its operator's run slots since it was
    // dispatched.
    bool capWaiting = false;
    if (scheduleMode == faabric::batch_scheduler::ModeFlux) {
        capWaiting = finishParidxRunFlux(
          faabric::util::funcParToString(msg, false), msg.executebatchsize());
    }

    int current = runningExecutors.load(std::memory_order_relaxed);

    while (current > 0) {
        if (runningExecutors.compare_exchange_weak(
              current, current - 1, std::memory_order_relaxed)) {
            break;
        }
    }

    // Its run slot and executor are free again, so its queue may dispatch.
    // Only now: a dispatcher woken any earlier would find neither free, and
    // nothing would wake it again. Under plain Pheromone the executor is the
    // worker's, so any queue may be the one waiting for it; so it is when a
    // queue was held back by a shared cap -- the worker's, or its operator's
    // held by another paridx -- and the slot then goes to the
    // queue whose next request descends from the oldest input.
    if (!decentralScheduler.fluxOwnsUnits() || capWaiting) {
        markAllDispatchPending();
    } else {
        markDispatchPending(faabric::util::getUserFuncPar(msg));
    }
}

double Scheduler::getAverageExecutors() const
{
    int64_t now = std::chrono::duration_cast<std::chrono::seconds>(
                    std::chrono::steady_clock::now().time_since_epoch())
                    .count();
    int64_t window = currentWindowSec.load(std::memory_order_relaxed);

    if (now > window) {
        return runningExecutors.load(std::memory_order_relaxed);
    }
    return lastSecondAverage.load(std::memory_order_relaxed);
}

std::shared_ptr<faabric::executor::Executor> Scheduler::claimExecutor(
  faabric::Message& msg)
{
    std::string funcStr = executorPoolKey(msg);
    auto pool = getExecutorPool(funcStr, true);

    // An idle executor, if there is one. No reset here: an executor resets
    // itself when its batch is done, before it comes back to the pool, so an
    // idle one is already clean. Resetting again re-instantiated the module
    // for nothing.
    {
        std::lock_guard<std::mutex> lock(pool->mx);
        while (!pool->idle.empty()) {
            faabric::executor::Executor* exec = pool->idle.back();
            pool->idle.pop_back();
            auto it = pool->all.find(exec);
            if (it != pool->all.end() && exec->tryClaim()) {
                SPDLOG_DEBUG(
                  "Reusing warm executor {} for {}", exec->id, funcStr);
                return it->second;
            }
        }
    }

    // None idle: a new one. Creating it instantiates the module, which is
    // slow, so the pool is not held meanwhile.
    SPDLOG_DEBUG("Scaling {} -> creating new executor", funcStr);
    auto executor =
      faabric::executor::getExecutorFactory()->createExecutor(msg);
    executor->tryClaim();
    size_t poolSize = 0;
    {
        std::lock_guard<std::mutex> lock(pool->mx);
        pool->all.emplace(executor.get(), executor);
        poolSize = pool->all.size();
    }

    // Other modes: a pool past its replica budget means something dispatched
    // around the cap (executorAvailable) -- each executor is a thread and a
    // module, and unchecked that ends in the OOM killer. Say which pool, at
    // most once a second.
    if (scheduleMode != faabric::batch_scheduler::ModeFlux) {
        int budget = 1;
        {
            faabric::util::SharedLock replicasLock(maxReplicasMx);
            auto it = maxReplicasMap.find(funcStr);
            if (it != maxReplicasMap.end()) {
                budget = it->second;
            }
        }
        int64_t nowMs = faabric::util::getGlobalClock().epochMillis();
        int64_t lastMs =
          lastPoolOverBudgetLogMs.load(std::memory_order_relaxed);
        if (static_cast<int64_t>(poolSize) > budget && nowMs - lastMs >= 1000 &&
            lastPoolOverBudgetLogMs.compare_exchange_strong(lastMs, nowMs)) {
            SPDLOG_WARN("Executor pool {} on {} has {} executors, past its "
                        "budget of {} (max_executors {})",
                        funcStr,
                        thisHost,
                        poolSize,
                        budget,
                        maxExecutors);
        }
    }
    return executor;
}

void Scheduler::setThreadResultLocally(uint32_t appId,
                                       uint32_t msgId,
                                       int32_t returnValue,
                                       faabric::transport::Message& message)
{
    faabric::util::FullLock lock(mx);
    threadResultMessages.insert(std::make_pair(msgId, std::move(message)));
}

std::vector<std::pair<uint32_t, int32_t>> Scheduler::awaitThreadResults(
  std::shared_ptr<faabric::BatchExecuteRequest> req,
  int timeoutMs)
{
    std::vector<std::pair<uint32_t, int32_t>> results;
    results.reserve(req->messages_size());
    for (int i = 0; i < req->messages_size(); i++) {
        uint32_t messageId = req->messages().at(i).id();

        auto msgResult = faabric::planner::getPlannerClient().getMessageResult(
          req->appid(), messageId, timeoutMs);
        results.emplace_back(messageId, msgResult.returnvalue());
    }

    return results;
}

size_t Scheduler::getCachedMessageCount()
{
    return threadResultMessages.size();
}

void Scheduler::setThisHostResources(faabric::HostResources& res)
{
    addHostToGlobalSet(thisHost, std::make_shared<faabric::HostResources>(res));
    conf.overrideCpuCount = res.slots();
}

// --------------------------------------------
// EXECUTION GRAPH
// --------------------------------------------

#define CHAINED_SET_PREFIX "chained_"
std::string getChainedKey(unsigned int msgId)
{
    return std::string(CHAINED_SET_PREFIX) + std::to_string(msgId);
}

// ----------------------------------------
// MIGRATION
// ----------------------------------------

std::shared_ptr<faabric::PendingMigration>
Scheduler::checkForMigrationOpportunities(faabric::Message& msg,
                                          int overwriteNewGroupId)
{
    int appId = msg.appid();
    int groupId = msg.groupid();
    int groupIdx = msg.groupidx();
    SPDLOG_DEBUG("Message {}:{}:{} checking for migration opportunities",
                 appId,
                 groupId,
                 groupIdx);

    // TODO: maybe we could move this into a broker-specific function?
    int newGroupId = 0;
    if (groupIdx == 0) {
        // To check for migration opportunities, we request a scheduling
        // decision for the same batch execute request, but setting the
        // migration flag
        auto req =
          faabric::util::batchExecFactory(msg.user(), msg.function(), 1);
        faabric::util::updateBatchExecAppId(req, msg.appid());
        faabric::util::updateBatchExecGroupId(req, msg.groupid());
        req->set_type(faabric::BatchExecuteRequest::MIGRATION);
        auto decision = planner::getPlannerClient().callFunctions(req);

        // Update the group ID if we want to migrate
        if (decision == DO_NOT_MIGRATE_DECISION) {
            newGroupId = groupId;
        } else {
            newGroupId = decision.groupId;
        }

        // Send the new group id to all the members of the group
        auto groupIdxs = broker.getIdxsRegisteredForGroup(groupId);
        groupIdxs.erase(0);
        for (const auto& recvIdx : groupIdxs) {
            broker.sendMessage(
              groupId, 0, recvIdx, BYTES_CONST(&newGroupId), sizeof(int));
        }
    } else if (overwriteNewGroupId == 0) {
        std::vector<uint8_t> bytes = broker.recvMessage(groupId, 0, groupIdx);
        newGroupId = faabric::util::bytesToInt(bytes);
    } else {
        // In some settings, like tests, we already know the new group id, so
        // we can set it here (and in fact, we need to do so when faking two
        // hosts)
        newGroupId = overwriteNewGroupId;
    }

    bool appMustMigrate = newGroupId != groupId;
    if (!appMustMigrate) {
        return nullptr;
    }

    msg.set_groupid(newGroupId);
    broker.waitForMappingsOnThisHost(newGroupId);
    std::string newHost = broker.getHostForReceiver(newGroupId, groupIdx);

    auto migration = std::make_shared<faabric::PendingMigration>();
    migration->set_appid(appId);
    migration->set_groupid(newGroupId);
    migration->set_groupidx(groupIdx);
    migration->set_srchost(thisHost);
    migration->set_dsthost(newHost);

    return migration;
}

// ----------------------------------
// Status Collection
// ----------------------------------
int Scheduler::getMonitoredInfoTest()
{
    return 0;
}

void Scheduler::updateHosts(const std::vector<std::string>& hosts)
{
    SPDLOG_DEBUG("updateHosts: Updating hosts with {} entries", hosts.size());
    SPDLOG_DEBUG("updateHosts: trying to acquire mx lock");
    faabric::util::FullLock lock(mx);
    SPDLOG_DEBUG("updateHosts: acquired mx lock");
    if (hosts.empty()) {
        SPDLOG_ERROR("No hosts provided to updateHosts");
        throw std::runtime_error("No hosts provided to updateHosts");
        return;
    }
    registeredHostsMap.clear();
    for (const auto& host : hosts) {
        registeredHostsMap.emplace(host, host);
    }

    // std::ostringstream oss;
    // oss << "Registered hosts:\n";
    // for (const auto& [key, value] : registeredHostsMap) {
    //     oss << key << "=" << value << ";\n";
    // }
    // SPDLOG_INFO("updateHosts: {}", oss.str());

    hostMap = convertHostMap(registeredHostsMap);
    faabric::state::getGlobalState().updateHosts(hostMap);
}

void Scheduler::storeMigrateState(
  std::map<std::string, std::vector<uint8_t>>&& migrateState)
{
    faabric::util::FullLock lock(migratedStateMapMx);
    if (migrateState.empty()) {
        SPDLOG_DEBUG("Received empty migrate state, nothing to store");
        return;
    }
    migratedStateMap.merge(migrateState);
}

void Scheduler::updateActiveHosts(
  const std::map<std::string, faabric::batch_scheduler::ScheduledOperator>&
    scheduledOperatorMap)
{
    std::set<std::string> uniqueIps;
    for (const auto& [opName, op] : scheduledOperatorMap) {
        for (const auto& [ip, weight] : op.weightDist) {
            if (!ip.empty()) {
                uniqueIps.insert(ip);
            }
        }
    }

    if (!uniqueIps.empty()) {
        activeHosts.clear();
        for (const auto& ip : uniqueIps) {
            auto it = hostMap.find(ip);
            if (it != hostMap.end()) {
                activeHosts[ip] = it->second;
            }
        }
    } else {
        activeHosts = hostMap;
    }
}

Scheduler::StateUpdateCost Scheduler::updateStatesInfo(
  const std::map<std::string, faabric::batch_scheduler::ScheduledOperator>&
    scheduledOperatorMap,
  const std::map<std::string, faabric::batch_scheduler::FunctionStateInfo>&
    statesInfo,
  int migrationVersion,
  bool isInitialization,
  std::map<std::string, std::set<std::string>>& transDestinationMap,
  std::map<std::string, std::set<std::string>>& transSourceMap,
  bool resumeAfter)
{
    SPDLOG_DEBUG("State Update: Starting state update for migration version {}",
                migrationVersion);
    StateUpdateCost cost;
    auto& clock = faabric::util::getGlobalClock();
    // Paused already if the re-plan's first round got here; if not, from now.
    int64_t pausedAtUs = replanPauseStartUs.load(std::memory_order_acquire);
    int64_t pauseStartUs = pausedAtUs > 0 ? pausedAtUs : clock.epochMicros();
    replanPauseStartUs.store(pauseStartUs, std::memory_order_release);
    isUpdateState.store(true, std::memory_order_release);
    faabric::util::FullLock stateLock(stateUpdateMx);
    SPDLOG_DEBUG("State Update: Acquired stateUpdateMx lock");
    faabric::util::FullLock lock(mx);
    faabric::util::FullLock rflock(reconfigMx);
    SPDLOG_DEBUG("State Update: Acquired mx and reconfigMx locks");
    // 1. Update the local max replicas map based on the new scheduling
    // decision.
    {
        faabric::util::FullLock replicasLock(maxReplicasMx);
        calculateMaxReplicas(scheduledOperatorMap);
    }
    // 2. Update the local scheduler and update the states info in decentralized
    // scheduler. A router that got in before the pause still holds the
    // tables; wait it out rather than clear them under it.
    {
        faabric::util::FullLock routeLock(routeSwapMx);
        updateActiveHosts(scheduledOperatorMap);
        decentralScheduler.resetScheduler();
        decentralScheduler.setScheuduledOperatorMap(scheduledOperatorMap);
        // update runtime summary and states info.
        decentralScheduler.syncStatesInfo(statesInfo);
    }

    // If it's initialization, we don't need to migrate. Just return after
    // updating the states info.
    if (isInitialization) {
        // ModeFlux: a re-plan with nothing in flight (reschedule mode 1).
        // The state goes below, so this worker holds no unit any more: each
        // is admitted again against its owner in Redis, which the planner
        // may just have changed (replaceStaticStateFlux).
        if (scheduleMode == faabric::batch_scheduler::ModeFlux) {
            {
                faabric::util::FullLock unitsLock(fluxKnownUnitsMx);
                fluxKnownUnits.clear();
            }
            clearFluxMigrationState();
        }
        createLocalState(statesInfo);
        replanPauseStartUs.store(0, std::memory_order_release);
        isUpdateState = false;
        // Dispatching was paused for the update: resume it.
        markAllDispatchPending();
        chainedWake.notify();
        SPDLOG_DEBUG(
          "State Update: initialization complete, no migration needed");
        cost.pauseUs = clock.epochMicros() - pauseStartUs;
        return cost;
    }

    currentMigrationVersion = migrationVersion;
    std::set<std::string> migrationDestinations = transDestinationMap[thisHost];
    std::set<std::string> migrationSources = transSourceMap[thisHost];

    // 3. Prepare the migration request: state and in-flight messages

    SPDLOG_DEBUG("State Update: Migration data start");

    int64_t packStartUs = clock.epochMicros();
    auto migrationStatesMap = packState(statesInfo);
    auto migrationMessagesMap = packMessage();
    for (const auto& [destHost, funcData] : migrationStatesMap) {
        for (const auto& [funcPar, bytes] : funcData) {
            cost.stateBytes += static_cast<int64_t>(bytes.size());
            if (destHost != thisHost) {
                cost.sentStateBytes += static_cast<int64_t>(bytes.size());
            }
        }
    }
    for (const auto& [destHost, batchPtr] : migrationMessagesMap) {
        if (!batchPtr) {
            continue;
        }
        cost.queuedMessages += batchPtr->messages_size();
        if (destHost != thisHost) {
            cost.sentMessages += batchPtr->messages_size();
        }
    }
    int64_t sendStartUs = clock.epochMicros();
    cost.packUs = sendStartUs - packStartUs;

    transferData(migrationVersion,
                 migrationStatesMap,
                 std::move(migrationMessagesMap),
                 migrationDestinations);
    int64_t waitStartUs = clock.epochMicros();
    cost.sendUs = waitStartUs - sendStartUs;

    SPDLOG_DEBUG("State Update: Migration hurdle");

    // 4. Wait until migration is completed.
    size_t expectedCount = migrationSources.size();

    SPDLOG_DEBUG("Migration Version {}: Waiting for data from {} hosts",
                 migrationVersion,
                 expectedCount);

    if (expectedCount > 0) {
        std::unique_lock<std::mutex> lock(migrationMx);
        migrationCv.wait_for(
          lock,
          std::chrono::seconds(10),
          [this, migrationVersion, expectedCount] {
              return receivedMigrationSources[migrationVersion].size() >=
                     expectedCount;
          });
    }

    cost.waitUs = clock.epochMicros() - waitStartUs;

    createLocalState(statesInfo);

    {
        // Loaded once: what came in for this version must not be loaded
        // again over newer state at the next one.
        faabric::util::FullLock migrateStateLock(migratedStateMapMx);
        auto& stateServer = faabric::state::getGlobalState();
        stateServer.loadMigrateState(migratedStateMap);
        migratedStateMap.clear();
    }

    SPDLOG_DEBUG(
      "State Update: states reallocation complete, reschedule requests now");

    if (resumeAfter) {
        auto resumed = resumeAfterReplan(migrationVersion);
        cost.pauseUs = resumed.pauseUs;
    } else {
        // The planner resumes every worker together once all are here.
        cost.pauseUs = clock.epochMicros() - pauseStartUs;
    }

    SPDLOG_INFO("State update {} {} {} after {} ms paused: pack {} / send {} "
                "/ wait {} us, {} state bytes ({} sent), {} queued requests "
                "({} sent)",
                migrationVersion,
                resumeAfter ? "resumed" : "migrated, still paused,",
                thisHost,
                cost.pauseUs / 1000,
                cost.packUs,
                cost.sendUs,
                cost.waitUs,
                cost.stateBytes,
                cost.sentStateBytes,
                cost.queuedMessages,
                cost.sentMessages);
    return cost;
}

Scheduler::StateUpdateCost Scheduler::pauseForReplan(int migrationVersion)
{
    StateUpdateCost cost;
    auto& clock = faabric::util::getGlobalClock();
    int64_t startUs = clock.epochMicros();
    replanPauseStartUs.store(startUs, std::memory_order_release);
    // From here no batch starts, nothing is routed, and what arrives waits
    // in chainedCallMsgs to be routed by the new tables after the resume.
    isUpdateState.store(true, std::memory_order_release);
    // Wait out every batch already running: each holds stateUpdateMx shared
    // until it has finished and checks isUpdateState again once it has it.
    {
        faabric::util::FullLock stateLock(stateUpdateMx);
    }
    // And a router already past its check: it routes under routeSwapMx.
    {
        faabric::util::FullLock routeLock(routeSwapMx);
    }
    cost.drainUs = clock.epochMicros() - startUs;
    SPDLOG_INFO("State update {}: {} paused in {} us",
                migrationVersion,
                thisHost,
                cost.drainUs);
    return cost;
}

Scheduler::StateUpdateCost Scheduler::resumeAfterReplan(int migrationVersion)
{
    StateUpdateCost cost;
    auto& clock = faabric::util::getGlobalClock();
    int64_t pausedAtUs = replanPauseStartUs.exchange(0);
    isUpdateState.store(false, std::memory_order_release);
    // Dispatching was paused for the update: resume it.
    markAllDispatchPending();
    chainedWake.notify();
    cost.pauseUs = pausedAtUs > 0 ? clock.epochMicros() - pausedAtUs : 0;

    // What the other workers handed over, routed to here by the new tables.
    while (!migratedMsgs.empty()) {
        auto msgBatch = migratedMsgs.dequeue();
        enqueueMessageBatch(std::move(msgBatch));
    }
    {
        std::lock_guard<std::mutex> lock(migrationMx);
        receivedMigrationSources.erase(migrationVersion);
    }
    SPDLOG_INFO("State update {}: {} resumed after {} ms paused",
                migrationVersion,
                thisHost,
                cost.pauseUs / 1000);
    return cost;
}

void Scheduler::calculateMaxReplicas(
  const std::map<std::string, faabric::batch_scheduler::ScheduledOperator>&
    scheduledOperatorMap)
{
    maxReplicasMap.clear();

    // ModeFlux derives no per-function budgets. executorAvailable scales on
    // demand against maxExecutors instead, so leaving the map empty is the
    // intended state rather than a missing step.
    if (scheduleMode == faabric::batch_scheduler::ModeFlux) {
        return;
    }

    // Weight-derived budgets, renormalised below so they sum to maxExecutors.
    std::map<std::string, int> tempMaxReplicasMap;
    // Planner-supplied absolute budgets (Binpack mode 0), used verbatim.
    std::map<std::string, int> absoluteReplicasMap;

    // Spreads an absolute per-host budget over that host's instances of one
    // operator, remainder to the lowest parallelism ids, at least one each.
    auto splitAbsolute = [&](const std::string& userFunc,
                             const std::map<int, std::string>& parallelismDist,
                             int hostBudget) {
        int localInstances = 0;
        for (const auto& [parId, ip] : parallelismDist) {
            if (ip == thisHost) {
                localInstances++;
            }
        }
        if (localInstances == 0) {
            return;
        }
        int base = hostBudget / localInstances;
        int remainder = hostBudget % localInstances;
        int seen = 0;
        for (const auto& [parId, ip] : parallelismDist) {
            if (ip != thisHost) {
                continue;
            }
            int maxReplica = base + (seen < remainder ? 1 : 0);
            if (maxReplica < 1) {
                maxReplica = 1;
            }
            absoluteReplicasMap[userFunc + "/" + std::to_string(parId)] =
              maxReplica;
            seen++;
        }
    };

    for (const auto& [operatorName, operatorInfo] : scheduledOperatorMap) {
        if (operatorInfo.weightDist.count(thisHost) <= 0) {
            continue;
        }
        std::string userFunc = util::splitUserFunc(operatorName).first + "/" +
                               util::splitUserFunc(operatorName).second;

        auto execIt = operatorInfo.executorDist.find(thisHost);
        bool absolute = execIt != operatorInfo.executorDist.end();
        int hostBudget = absolute ? std::max(1, execIt->second) : 0;

        if (operatorInfo.node.type == faabric::batch_scheduler::STATELESS) {
            if (absolute) {
                absoluteReplicasMap[userFunc + "/0"] = hostBudget;
            } else {
                int maxReplica = std::round(
                  operatorInfo.weightDist.at(thisHost) * maxExecutors);
                tempMaxReplicasMap[userFunc + "/0"] = maxReplica;
            }
        } else if (operatorInfo.node.type ==
                   faabric::batch_scheduler::STATEFUL) {
            if (absolute) {
                splitAbsolute(
                  userFunc, operatorInfo.parallelismDist, hostBudget);
            } else {
                double totalWeight = operatorInfo.weightDist.at(thisHost);
                int totalInstsances = 0;
                for (const auto& [parId, ip] : operatorInfo.parallelismDist) {
                    if (ip == thisHost) {
                        totalInstsances++;
                    }
                }
                double instanceWeight =
                  totalWeight / static_cast<double>(totalInstsances);
                for (const auto& [parId, ip] : operatorInfo.parallelismDist) {
                    if (ip == thisHost) {
                        int maxReplica =
                          std::round(instanceWeight * maxExecutors);
                        tempMaxReplicasMap[userFunc + "/" +
                                           std::to_string(parId)] = maxReplica;
                    }
                }
            }
        } else if (operatorInfo.node.type ==
                   faabric::batch_scheduler::PARTITIONED_STATEFUL) {
            if (absolute) {
                splitAbsolute(
                  userFunc, operatorInfo.parallelismDist, hostBudget);
            } else {
                for (const auto& [parId, ip] : operatorInfo.parallelismDist) {
                    if (ip == thisHost) {
                        double weight = operatorInfo.weightDist.at(thisHost);
                        int maxReplica = std::round(weight * maxExecutors);
                        tempMaxReplicasMap[userFunc + "/" +
                                           std::to_string(parId)] = maxReplica;
                    }
                }
            }
        }
    }

    int absoluteTotal = 0;
    for (const auto& [funcStr, maxReplica] : absoluteReplicasMap) {
        maxReplicasMap[funcStr] = maxReplica;
        absoluteTotal += maxReplica;
    }

    // Renormalise whatever is left on the weight-derived path so the host's
    // replicas add up to maxExecutors, minus what the absolute budgets already
    // claimed. Absolute budgets are deliberately not rescaled: the planner
    // sized them against measured throughput and may legitimately exceed
    // maxExecutors.
    int totalReplicas = 0;
    for (const auto& [funcStr, maxReplica] : tempMaxReplicasMap) {
        totalReplicas += maxReplica;
    }
    if (totalReplicas > 0) {
        int remainingBudget = std::max(1, maxExecutors - absoluteTotal);
        double scaleFactor = static_cast<double>(remainingBudget) /
                             static_cast<double>(totalReplicas);
        for (const auto& [funcStr, maxReplica] : tempMaxReplicasMap) {
            int scaledMaxReplica =
              std::ceil(static_cast<double>(maxReplica) * scaleFactor);
            if (scaledMaxReplica <= 0) {
                scaledMaxReplica = 1;
            }
            maxReplicasMap[funcStr] = scaledMaxReplica;
        }
    }

    if (absoluteTotal > maxExecutors) {
        SPDLOG_WARN("Planner executor budget for this host is {} but "
                    "maxExecutors is {}; honouring the planner",
                    absoluteTotal,
                    maxExecutors);
    }
}

void Scheduler::logFluxExecutorCensus(const std::string& blockedFunc)
{
    auto nowMs = faabric::util::getGlobalClock().epochMillis();
    auto last = lastFluxExecutorLogMs.load(std::memory_order_relaxed);
    if (nowMs - last < 1000) {
        return;
    }
    if (!lastFluxExecutorLogMs.compare_exchange_strong(last, nowMs)) {
        // Another thread is logging this second.
        return;
    }

    // Ordered, so the same operator sits in the same place from one line to
    // the next; `executors` itself is unordered. Under ModeFlux each pool
    // serves a whole operator.
    std::map<std::string, std::pair<int, int>> census; // op -> {free, total}
    int total = 0;
    std::vector<std::pair<std::string, std::shared_ptr<ExecutorPool>>> pools;
    {
        faabric::util::SharedLock lock(executorPoolsMx);
        pools.assign(executorPools.begin(), executorPools.end());
    }
    for (const auto& [funcStr, pool] : pools) {
        std::lock_guard<std::mutex> lock(pool->mx);
        census[funcStr] = { static_cast<int>(pool->idle.size()),
                            static_cast<int>(pool->all.size()) };
        total += static_cast<int>(pool->all.size());
    }

    std::ostringstream oss;
    bool first = true;
    for (const auto& [funcStr, counts] : census) {
        if (!first) {
            oss << ", ";
        }
        first = false;
        oss << funcStr << " " << counts.first << "/" << counts.second;
    }

    SPDLOG_DEBUG("Flux {} at its cap of {} running batches on {}; worker holds "
                 "{} executors [free/total per operator]: {}",
                 blockedFunc,
                 maxExecutors,
                 thisHost,
                 total,
                 oss.str());
}

namespace {
using faabric::batch_scheduler::StateAwareScheduler;

// Ownership of a unit of state lives in Redis; its epoch sits next to it and
// only ever grows. See StateAwareScheduler::fluxOwnerKey.
std::string fluxOwnerKey(const std::string& unitKey)
{
    return StateAwareScheduler::fluxOwnerKey(unitKey);
}

std::string fluxEpochKey(const std::string& unitKey)
{
    return StateAwareScheduler::fluxEpochKey(unitKey);
}
}

std::string Scheduler::admitMessageFlux(const faabric::Message& msg,
                                        const std::string& userFuncPar,
                                        const std::string& unitKey)
{
    {
        faabric::util::SharedLock lock(fluxKnownUnitsMx);
        if (fluxKnownUnits.contains(unitKey)) {
            return "";
        }
    }

    // The DAG is the only description of an operator under ModeFlux, and
    // every worker holds one from registerApp.
    std::string userFunc = msg.user() + "_" + msg.function();
    auto node = decentralScheduler.lookupNode(userFunc);
    if (node == nullptr ||
        node->type == faabric::batch_scheduler::NodeType::STATELESS) {
        // Stateless, or not an operator we know. Remember that so the lookup
        // above short-circuits every later message for it.
        faabric::util::FullLock lock(fluxKnownUnitsMx);
        fluxKnownUnits.insert(unitKey);
        return "";
    }
    bool isPartitioned = StateAwareScheduler::fluxIsPartitioned(*node);

    // Redis decides who holds the unit. Routers claim every unit of an
    // operator before routing to any of it, so claiming here only ever wins
    // for a unit nobody has claimed -- and then the request is already here.
    std::string owner;
    try {
        owner =
          redis::Redis::getState().claimOrGet(fluxOwnerKey(unitKey), thisHost);
    } catch (const std::exception& e) {
        SPDLOG_ERROR(
          "Flux could not read the owner of {}: {}", unitKey, e.what());
        return "";
    }
    if (owner != thisHost) {
        SPDLOG_DEBUG("Flux {} does not hold {}, forwarding to its owner {}",
                     thisHost,
                     unitKey,
                     owner);
        return owner;
    }

    faabric::util::FullLock lock(fluxKnownUnitsMx);
    // Another thread may have admitted it while we were in Redis.
    if (fluxKnownUnits.contains(unitKey)) {
        return "";
    }
    try {
        // A partitioned paridx is split by shard across workers, so nobody
        // owns it as a whole and the per-paridx ownership check cannot apply.
        // Keep any copy already here either way: for a partitioned paridx it
        // may hold other shards' keys, some of which arrived by migration.
        faabric::state::getGlobalState().getOrCreateFS(msg.user(),
                                                       msg.function(),
                                                       msg.parallelismid(),
                                                       isPartitioned,
                                                       !isPartitioned);
    } catch (const std::exception& e) {
        SPDLOG_ERROR("Flux could not create state for {} on {}: {}",
                     unitKey,
                     thisHost,
                     e.what());
        return "";
    }
    fluxKnownUnits.insert(unitKey);
    SPDLOG_DEBUG("Flux admits {} on {}", unitKey, thisHost);
    return "";
}

// ----------------------------------
// ModeFlux rebalancing
// ----------------------------------

std::shared_ptr<std::shared_mutex> Scheduler::getFluxUnitLock(
  const std::string& unitKey)
{
    {
        faabric::util::SharedLock lock(fluxUnitLocksMx);
        auto it = fluxUnitLocks.find(unitKey);
        if (it != fluxUnitLocks.end()) {
            return it->second;
        }
    }

    // Entries are never erased: a running batch holds its lock through the
    // shared_ptr, and the map is bounded by the number of units anyway.
    faabric::util::FullLock lock(fluxUnitLocksMx);
    auto [it, inserted] =
      fluxUnitLocks.try_emplace(unitKey, std::make_shared<std::shared_mutex>());
    return it->second;
}

bool Scheduler::divertMessageFlux(
  std::unique_ptr<faabric::Message>& msg,
  const std::string& unitKey,
  std::map<std::string, std::list<std::unique_ptr<faabric::Message>>>& forwards,
  std::set<uint64_t>* forwardedRounds)
{
    if (fluxRouteRecords.load(std::memory_order_acquire) == 0) {
        return false;
    }

    {
        faabric::util::SharedLock lock(fluxMigrationMx);
        if (!fluxMigratingUnits.contains(unitKey) &&
            !fluxMovedUnits.contains(unitKey)) {
            return false;
        }
    }

    // Leaving or gone. Parking writes, so look again under the exclusive
    // lock: the migration may have finished in between.
    faabric::util::FullLock lock(fluxMigrationMx);
    if (fluxMigratingUnits.contains(unitKey)) {
        fluxPendingMsgs[unitKey].push_back(std::move(msg));
        return true;
    }

    auto movedIt = fluxMovedUnits.find(unitKey);
    if (movedIt != fluxMovedUnits.end()) {
        countForward(*msg);
        fluxCounters.fwdTombstone.fetch_add(1, std::memory_order_relaxed);
        forwards[movedIt->second.host()].push_back(std::move(msg));
        if (forwardedRounds != nullptr) {
            auto roundIt = fluxMovedRound.find(unitKey);
            if (roundIt != fluxMovedRound.end()) {
                forwardedRounds->insert(roundIt->second);
            }
        }
        return true;
    }

    return false;
}

bool Scheduler::lockUnitForDispatchFlux(
  const std::string& unitKey,
  std::map<std::string, std::unique_ptr<faabric::util::SharedLock>>& locks)
{
    if (locks.contains(unitKey)) {
        return true;
    }

    // Lock first, then check: a migration marks the unit before it takes the
    // lock exclusively, so either we see the mark here, or we hold the lock
    // before the migration does and it waits for this batch to finish.
    auto unitLock = std::make_unique<faabric::util::SharedLock>(
      *getFluxUnitLock(unitKey), std::try_to_lock);
    if (!unitLock->owns_lock()) {
        return false;
    }
    if (fluxRouteRecords.load(std::memory_order_acquire) > 0) {
        faabric::util::SharedLock lock(fluxMigrationMx);
        if (fluxMigratingUnits.contains(unitKey) ||
            fluxMovedUnits.contains(unitKey)) {
            return false;
        }
    }

    locks.emplace(unitKey, std::move(unitLock));
    return true;
}

void Scheduler::returnUndispatchableFlux(std::unique_ptr<faabric::Message> msg,
                                         const std::string& unitKey)
{
    std::string forwardTo;
    {
        faabric::util::FullLock lock(fluxMigrationMx);
        if (fluxMigratingUnits.contains(unitKey)) {
            // The migration forwards it with the unit, or puts it back.
            fluxPendingMsgs[unitKey].push_back(std::move(msg));
            return;
        }
        auto movedIt = fluxMovedUnits.find(unitKey);
        if (movedIt != fluxMovedUnits.end()) {
            forwardTo = movedIt->second.host();
        }
    }

    if (!forwardTo.empty()) {
        countForward(*msg);
        fluxCounters.fwdTombstone.fetch_add(1, std::memory_order_relaxed);
        std::list<std::unique_ptr<faabric::Message>> forward;
        forward.push_back(std::move(msg));
        faabric::scheduler::getFunctionCallClient(forwardTo)
          ->executeFunctionsBatch(std::move(forward));
        return;
    }

    // Neither: the lock was busy for a moment. Back in its queue, and try
    // again.
    std::string userFuncPar = faabric::util::getUserFuncPar(*msg);
    {
        faabric::util::SharedLock lock(waitingQueuesMx);
        auto it = waitingQueues.find(userFuncPar);
        if (it != waitingQueues.end()) {
            it->second->addMessage(std::move(msg));
        }
    }
    markDispatchPending(userFuncPar);
}

std::vector<faabric::ShardMove> Scheduler::getFluxShardMoves()
{
    faabric::util::SharedLock lock(fluxMigrationMx);
    std::vector<faabric::ShardMove> moves;
    moves.reserve(fluxMovedUnits.size());
    for (const auto& [unitKey, move] : fluxMovedUnits) {
        moves.push_back(move);
    }
    return moves;
}

void Scheduler::clearFluxMigrationState()
{
    faabric::util::FullLock lock(fluxMigrationMx);
    fluxMigratingUnits.clear();
    fluxPendingMsgs.clear();
    fluxMovedUnits.clear();
    fluxMovedRound.clear();
    fluxMovedOutAtUs.clear();
    fluxRouteRecords.store(0, std::memory_order_release);
}

void Scheduler::fluxRebalanceLoop()
{
    auto& clock = faabric::util::getGlobalClock();
    int64_t lastRoundMs = clock.epochMillis();
    while (!stopThreadTimer) {
        int period = fluxRebalancePeriod > 0 ? fluxRebalancePeriod : 1000;
        // ModeFlux rebalances as soon as the planner's advice arrives with
        // its stats round: with advice made for this very period, and before
        // the period's new inputs take up the room claimed for this worker's
        // backlog. Not within half a period of the last round, and if no
        // advice comes in twice the period, anyway. Every other mode, and
        // plain Pheromone, every period. Sleep in short steps so a long period
        // does not hold up shutdown.
        bool byAdvice = scheduleMode == faabric::batch_scheduler::ModeFlux &&
                        fluxRebalancePeriod > 0 &&
                        decentralScheduler.fluxOwnsUnits();
        if (byAdvice) {
            int64_t earliestMs = lastRoundMs + period / 2;
            int64_t latestMs = lastRoundMs + 2 * static_cast<int64_t>(period);
            // Meanwhile, every admission window, the stateless requests
            // queued here past it are sent on as routing would send them.
            int64_t spillEveryMs =
              std::max<int64_t>(1,
                                static_cast<int64_t>(
                                  decentralScheduler.fluxAdmitWaitUs() / 1000));
            int64_t nextSpillMs = clock.epochMillis() + spillEveryMs;
            while (!stopThreadTimer) {
                int64_t nowMs = clock.epochMillis();
                if (nowMs >= latestMs ||
                    (nowMs >= earliestMs &&
                     fluxAdviceArrived.exchange(false,
                                                std::memory_order_acq_rel))) {
                    break;
                }
                if (nowMs >= nextSpillMs) {
                    try {
                        spillStatelessFlux();
                    } catch (const std::exception& e) {
                        SPDLOG_ERROR("Flux moving stateless requests on {} "
                                     "failed: {}",
                                     thisHost,
                                     e.what());
                    }
                    nextSpillMs = clock.epochMillis() + spillEveryMs;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        } else {
            auto wakeAtMs = clock.epochMillis() + period;
            while (!stopThreadTimer && clock.epochMillis() < wakeAtMs) {
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
        }

        if (stopThreadTimer) {
            break;
        }
        lastRoundMs = clock.epochMillis();

        // Close the measurement window whether or not we rebalance: the stats
        // report what it measured.
        rollFluxParidxWindows();

        if (scheduleMode != faabric::batch_scheduler::ModeFlux ||
            fluxRebalancePeriod <= 0 || !decentralScheduler.fluxOwnsUnits()) {
            continue;
        }
        if (decentralScheduler.fluxDisabled(
              faabric::batch_scheduler::StateAwareScheduler::
                kFluxDisableRebalance)) {
            // Ablated: nothing moves, so whatever was given to cover this
            // worker's excess is room like any other.
            decentralScheduler.releaseFluxCover();
            continue;
        }

        try {
            rebalanceFlux();
        } catch (const std::exception& e) {
            SPDLOG_ERROR(
              "Flux rebalancing on {} failed: {}", thisHost, e.what());
        }
    }
}

void Scheduler::applyPheromoneStateAccess()
{
    // Plain Pheromone keeps state in Redis. Turned on here, it is turned off
    // here too, so a mode or setting chosen after it does not inherit it.
    auto& state = faabric::state::getGlobalState();
    if (scheduleMode == faabric::batch_scheduler::ModeFlux &&
        !decentralScheduler.fluxOwnsUnits()) {
        pheromoneSetRemoteState =
          pheromoneSetRemoteState || !state.accessRemote;
        state.accessRemote = true;
    } else if (pheromoneSetRemoteState) {
        state.accessRemote = false;
        pheromoneSetRemoteState = false;
    }
}

void Scheduler::pheromoneForwardLoop()
{
    while (!stopThreadTimer) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if (scheduleMode != faabric::batch_scheduler::ModeFlux ||
            !decentralScheduler.isPheromone()) {
            continue;
        }
        try {
            forwardDeferredPheromone();
        } catch (const std::exception& e) {
            SPDLOG_ERROR(
              "Pheromone forwarding on {} failed: {}", thisHost, e.what());
        }
    }
}

void Scheduler::forwardDeferredPheromone()
{
    int64_t nowUs = faabric::util::getGlobalClock().epochMicros();
    int64_t delayUs = static_cast<int64_t>(pheromoneForwardDelayMs) * 1000;
    auto due = [nowUs, delayUs](const faabric::Message& msg) {
        auto it = msg.metricrecorder().find(
          faabric::batch_scheduler::PHEROMONE_DEFER_KEY);
        return it != msg.metricrecorder().end() &&
               nowUs - it->second >= delayUs;
    };

    // Queues are only ever erased by reset(), which stops this thread first,
    // so the pointers outlive the lock.
    std::vector<faabric::util::BatchQueue*> queues;
    {
        faabric::util::SharedLock lock(waitingQueuesMx);
        for (const auto& [_, queue] : waitingQueues) {
            queues.push_back(queue.get());
        }
    }
    // Still in its queue means it has not started: no executor freed up for
    // it in time.
    std::vector<std::unique_ptr<faabric::Message>> forwards;
    for (auto* queue : queues) {
        auto taken = queue->takeIf(due);
        std::move(taken.begin(), taken.end(), std::back_inserter(forwards));
    }
    if (forwards.empty()) {
        return;
    }

    auto req = faabric::util::batchExecFactory("FAASM", "Func", 0);
    for (auto& msg : forwards) {
        msg->mutable_metricrecorder()->erase(
          faabric::batch_scheduler::PHEROMONE_DEFER_KEY);
        // Once forwarded, it runs wherever the coordinator sends it.
        countForward(*msg);
        req->add_messages()->Swap(msg.get());
    }
    fluxCounters.spilled.fetch_add(static_cast<int64_t>(forwards.size()),
                                   std::memory_order_relaxed);
    faabric::planner::getPlannerClient().enqueueFunctions(req);
}

void Scheduler::rebalanceFlux()
{
    // A new round: the units it hands off are told of together (FluxRoom).
    fluxRebalanceRound.fetch_add(1, std::memory_order_relaxed);
    if (fluxSpillRequests > 0) {
        SPDLOG_INFO("Flux {} moved on {} queued stateless requests over the "
                    "last round",
                    thisHost,
                    fluxSpillRequests);
        fluxSpillRequests = 0;
    }
    // The decisions' CPU time, up to the hand-overs.
    int64_t decideStartNs = faabric::util::getCpuTimeNano();
    auto snapshot = decentralScheduler.getClusterSnapshot();
    const auto& stats = snapshot->stats;

    double horizonUs =
      (fluxRebalancePeriod > 0 ? fluxRebalancePeriod : 1000) * 1000.0;
    double horizonSec = horizonUs / 1e6;
    // The executors this worker was measured to carry, as it reports them.
    double slots = fluxCapacitySlotsNow();
    double capacityUs = slots * horizonUs;
    auto loads = snapshotFluxParidxLoads();

    // The planner's advice: how much of this worker's excess each cover
    // target was given, and the room last known of each -- kept up to date
    // by the targets' replies. Rebalancing moves work to the cover targets
    // alone, each up to what it was given: never more than the planner
    // provided for -- what the excess has grown by since waits for a later
    // round -- and never to the spares or the rest, which are for routing.
    // Given nothing, nothing moves.
    double inputRateScale = decentralScheduler.fluxInputRateScale();
    auto advice = decentralScheduler.getFluxAdvice();
    std::map<std::string, double> quota;
    for (const auto& [ip, roomUs] : advice.roomUs) {
        if (ip != thisHost) {
            quota[ip] = roomUs;
        }
    }
    std::map<std::string, double> coverLeft;
    double coverTotalUs = 0;
    for (const auto& [ip, us] : advice.coverUs) {
        if (ip != thisHost && us > 0) {
            coverLeft[ip] = us;
            coverTotalUs += us;
        }
    }
    auto valueIn = [](const std::map<std::string, double>& map,
                      const std::string& ip) {
        auto it = map.find(ip);
        return it == map.end() ? 0.0 : it->second;
    };
    // Room for more on cover target `ip`: what the planner gave it and is not
    // used yet, as far as its room goes.
    auto roomOf = [&](const std::string& ip, int tier) {
        (void)tier;
        return std::min(valueIn(coverLeft, ip), valueIn(quota, ip));
    };
    // `us` sent to cover target `ip`.
    auto take = [&](const std::string& ip, int tier, double us) {
        (void)tier;
        quota[ip] = std::max(0.0, valueIn(quota, ip) - us);
        coverLeft[ip] = std::max(0.0, valueIn(coverLeft, ip) - us);
    };

    auto slotTimeOf = [&](const std::string& userFuncPar) {
        auto it = loads.find(fluxFuncParStrOf(userFuncPar));
        if (it != loads.end() && it->second.slotTimeUs > 0) {
            return it->second.slotTimeUs;
        }
        return snapshot->slotTimeOf(userFuncPar);
    };
    auto operatorOf = [](const std::string& userFuncPar) {
        auto [user, func, parStr] =
          faabric::util::splitUserFuncPar(userFuncPar);
        return user + "_" + func;
    };
    auto isStateless = [this](const std::string& userFuncPar) {
        auto [user, func, parStr] =
          faabric::util::splitUserFuncPar(userFuncPar);
        auto node = decentralScheduler.lookupNode(user + "_" + func);
        return node == nullptr ||
               node->type == faabric::batch_scheduler::NodeType::STATELESS;
    };

    struct FluxShipment
    {
        std::vector<std::string> units;
        std::map<std::string, int> stateless;
        // Executor time of the requests it carries, with that of the
        // stateless requests they set off there.
        double workUs = 0;
        // The operators (user_func) it carries work of.
        std::set<std::string> operators;
        // Whether its units go to bring an operator together (a merge)
        // rather than to take load off this worker (a split).
        bool merge = false;
    };
    std::map<std::string, FluxShipment> shipments;
    // Requests of each operator (user_func) this round ships to each target:
    // there once it has, though no stats show them yet.
    std::map<std::string, std::map<std::string, int>> shippedRequests;
    // The cover target to send `workUs` of operator `userFunc` to
    // (pickAdvisedTargetFlux), among those `admits` lets it go to with that
    // much left of what the planner gave them, by the placement rule for the
    // operator, what this round ships included -- one target filled before
    // the next -- or, with affinity ablated, the one with the most left.
    bool affinity = !decentralScheduler.fluxDisabled(
      StateAwareScheduler::kFluxDisableAffinity);
    auto pickTarget = [&](const std::string& userFunc,
                          double workUs,
                          int& tier,
                          const auto& admits) -> std::string {
        auto presenceOf = [&](const std::string& ip) {
            int presence = snapshot->presenceOf(ip, userFunc);
            auto targetIt = shippedRequests.find(ip);
            if (targetIt != shippedRequests.end()) {
                auto it = targetIt->second.find(userFunc);
                if (it != targetIt->second.end()) {
                    presence += it->second;
                }
            }
            return presence;
        };
        auto warmOf = [&](const std::string& ip) {
            return snapshot->runs(ip, userFunc);
        };
        auto roomFor = [&](const std::string& ip, int t) {
            return admits(ip) ? roomOf(ip, t) : 0.0;
        };
        return StateAwareScheduler::pickAdvisedTargetFlux(advice.preference,
                                                          advice.coverTargets,
                                                          advice.spareTargets,
                                                          /*cover=*/true,
                                                          workUs,
                                                          affinity,
                                                          roomFor,
                                                          presenceOf,
                                                          warmOf,
                                                          &tier);
    };

    // ---- What this worker cannot get through in time ----
    //
    //   X = queued stateful work + stateful work bound to arrive - C~
    //
    // in executor time over the round, each request with the stateless
    // requests it sets off here: its state excess, what of the work only it
    // can run it cannot get through. Busy over its last period -- its
    // requests waited the admission window or longer on average -- X is at
    // least all that is queued for its units (excessWorkUsFlux): the
    // stateful requests it was sent were held back by its own queue, so
    // what they show falls short of what it has to get through. The planner
    // reckons the same of it from its stats (planFluxOffload), and covers
    // it. Units of state alone move for it; stateless requests, queued or
    // new, are sent on as routing sends them (spillStatelessFlux).
    auto workerWork = fluxWorkerWorkOf();
    bool busy = fluxBusyLastPeriod.load(std::memory_order_relaxed);
    double pinnedUs = inputRateScale * workerWork.pinnedUsPerSec * horizonSec;
    double statefulQueuedUs =
      workerWork.queuedUs -
      std::min(workerWork.queuedUs, workerWork.statelessQueuedUs);
    double stateExcessUs = StateAwareScheduler::excessWorkUsFlux(
      statefulQueuedUs + pinnedUs, capacityUs, statefulQueuedUs, busy);
    // All it has to get through over the round, past its capacity: how
    // loaded it is, for the units' moves, and whether it is calm, for
    // merges.
    double excessUs = StateAwareScheduler::excessWorkUsFlux(
      workerWork.queuedUs + pinnedUs, capacityUs, workerWork.queuedUs, busy);
    // What this round moves: the state excess, as far as the planner
    // provided for.
    double goalUs = std::min(std::max(0.0, stateExcessUs), coverTotalUs);
    int budgetRequests = fluxMigrateRequests;

    // ---- Units of state, for the state excess ----
    //
    // What is queued for a unit and bound to arrive, which only its owner
    // can run. Moving a unit takes that with it:
    // over the next round, w = (B + l H) s^ of executor time, B its backlog,
    // l its arrivals, s^ the executor time one takes with what it sets off
    // here. Fewest state bytes per unit of w go first -- small state, much
    // work -- all units of a hand-over being frozen for as long as their
    // bytes take to ship -- until the goal is covered.
    struct UnitCandidate
    {
        std::string unitKey;
        std::string userFunc;
        // What moving it takes off here, which is what it takes up where
        // it goes.
        double workUs;
        double bytes;
        int backlog;
    };
    std::vector<UnitCandidate> chosenUnits;
    double needUs = goalUs;

    if (stateExcessUs > goalUs) {
        SPDLOG_DEBUG("Flux {} keeps {:.0f}us of its {:.0f}us state excess "
                     "for a later round: its cover targets were given "
                     "{:.0f}us",
                     thisHost,
                     stateExcessUs - goalUs,
                     stateExcessUs,
                     coverTotalUs);
    }
    if (needUs > 0 && decentralScheduler.fluxStatePinned()) {
        SPDLOG_DEBUG("Flux {} keeps its state: {:.0f}us too much, but state "
                     "is placed statically",
                     thisHost,
                     needUs);
    } else if (needUs > 0) {
        std::map<std::string, FluxUnitRate> unitRates;
        {
            std::lock_guard<std::mutex> lock(fluxParidxRunMx);
            unitRates = fluxUnitRates;
        }
        std::set<std::string> held;
        {
            faabric::util::SharedLock lock(fluxKnownUnitsMx);
            held = fluxKnownUnits;
        }
        std::map<std::string, int> heldShards;
        for (const auto& unitKey : held) {
            auto [userFuncPar, shardId] =
              StateAwareScheduler::splitFluxUnitKey(unitKey);
            if (shardId >= 0) {
                heldShards[userFuncPar]++;
            }
        }

        // A shard's bytes are taken as an even share of its paridx's:
        // counting them exactly would mean hashing every key.
        std::vector<UnitCandidate> candidates;
        std::map<std::string, double> paridxBytes;
        std::map<std::string,
                 std::map<int, faabric::util::BatchQueue::GroupSummary>>
          shardBacklogs;
        auto& state = faabric::state::getGlobalState();
        for (const auto& unitKey : held) {
            auto [userFuncPar, shardId] =
              StateAwareScheduler::splitFluxUnitKey(unitKey);
            if (shardId < 0 && isStateless(userFuncPar)) {
                continue;
            }
            {
                faabric::util::SharedLock lock(fluxMigrationMx);
                if (fluxMigratingUnits.contains(unitKey) ||
                    fluxMovedUnits.contains(unitKey)) {
                    continue;
                }
            }
            double slotTimeUs = slotTimeOf(userFuncPar);
            if (slotTimeUs <= 0) {
                continue;
            }

            int backlog = 0;
            {
                faabric::util::SharedLock lock(waitingQueuesMx);
                auto queueIt = waitingQueues.find(userFuncPar);
                if (queueIt != waitingQueues.end()) {
                    if (shardId < 0) {
                        backlog = queueIt->second->getMessagesCount();
                    } else {
                        auto summaryIt = shardBacklogs.find(userFuncPar);
                        if (summaryIt == shardBacklogs.end()) {
                            summaryIt =
                              shardBacklogs
                                .emplace(userFuncPar,
                                         queueIt->second->summaryBy(
                                           [](const faabric::Message& m) {
                                               return m.shardid();
                                           }))
                                .first;
                        }
                        auto shardIt = summaryIt->second.find(shardId);
                        if (shardIt != summaryIt->second.end()) {
                            backlog = shardIt->second.count;
                        }
                    }
                }
            }
            auto rateIt = unitRates.find(unitKey);
            double arrivalsPerSec =
              rateIt == unitRates.end() ? 0 : rateIt->second.ratePerSec;
            double requests = backlog + arrivalsPerSec * horizonSec;
            std::string userFunc = operatorOf(userFuncPar);
            double workUs =
              requests * (slotTimeUs + snapshot->downstreamOf(userFunc));
            if (workUs <= 0) {
                // Nothing queued for it and nothing arriving: moving it
                // would take nothing off this worker.
                continue;
            }

            auto [user, func, parStr] =
              faabric::util::splitUserFuncPar(userFuncPar);
            auto bytesIt = paridxBytes.find(userFuncPar);
            if (bytesIt == paridxBytes.end()) {
                bytesIt = paridxBytes
                            .emplace(userFuncPar,
                                     static_cast<double>(state.approxFSBytes(
                                       user, func, std::stoi(parStr))))
                            .first;
            }
            double bytes = shardId >= 0 ? bytesIt->second /
                                            std::max(1, heldShards[userFuncPar])
                                        : bytesIt->second;

            candidates.push_back({ unitKey, userFunc, workUs, bytes, backlog });
        }
        std::sort(candidates.begin(),
                  candidates.end(),
                  [](const auto& a, const auto& b) {
                      return a.bytes * b.workUs < b.bytes * a.workUs;
                  });
        double chosenUs = 0;
        for (auto& candidate : candidates) {
            if (chosenUs >= needUs) {
                break;
            }
            // A unit goes whole, with every request queued for it.
            if (!chosenUnits.empty() && candidate.backlog > budgetRequests) {
                continue;
            }
            chosenUs += candidate.workUs;
            budgetRequests -= candidate.backlog;
            chosenUnits.push_back(std::move(candidate));
        }
    }

    // -- Where each unit goes: most work first --
    //
    // The biggest while the cover targets' shares are whole.
    //
    // Load here now, and on `ip` once it has taken `extraUs` more on top of
    // what it reported and what this round already sends it: what a worker
    // has to get through before the next round, each request with what it
    // sets off there, over what it can -- here, as its excess counts it: a
    // busy worker is loaded at least to capacity plus its queue.
    double demandHereUs = capacityUs + excessUs;
    double loadNow = capacityUs > 0 ? demandHereUs / capacityUs
                                    : std::numeric_limits<double>::infinity();
    auto targetLoad = [&](const std::string& ip, double extraUs) {
        auto statsIt = stats.find(ip);
        if (statsIt == stats.end()) {
            return std::numeric_limits<double>::infinity();
        }
        const auto& targetStats = statsIt->second;
        double targetSlots =
          targetStats.workerslots() > 0
            ? StateAwareScheduler::capacitySlotsFlux(targetStats)
            : slots;
        double sentUs = shipments.contains(ip) ? shipments.at(ip).workUs : 0;
        double demandUs = StateAwareScheduler::demandWorkUsFlux(
                            targetStats, horizonUs, inputRateScale) +
                          sentUs + extraUs;
        return demandUs / (targetSlots * horizonUs);
    };
    std::stable_sort(
      chosenUnits.begin(), chosenUnits.end(), [](const auto& a, const auto& b) {
          return a.workUs > b.workUs;
      });

    double movedUs = 0;
    int unitsPicked = 0;
    int unitsStay = 0;
    for (const auto& candidate : chosenUnits) {
        double loadHere =
          capacityUs > 0
            ? (demandHereUs - movedUs - candidate.workUs) / capacityUs
            : std::numeric_limits<double>::infinity();
        auto relieves = [&](const std::string& ip) {
            return std::max(loadHere, targetLoad(ip, candidate.workUs)) <
                   loadNow;
        };
        int tier = -1;
        std::string target =
          pickTarget(candidate.userFunc, candidate.workUs, tier, relieves);
        if (target.empty()) {
            unitsStay++;
            continue;
        }
        auto& shipment = shipments[target];
        shipment.units.push_back(candidate.unitKey);
        shipment.workUs += candidate.workUs;
        shipment.operators.insert(candidate.userFunc);
        shippedRequests[target][candidate.userFunc] += candidate.backlog;
        take(target, tier, candidate.workUs);
        movedUs += candidate.workUs;
        unitsPicked++;
    }

    if (unitsPicked > 0 || unitsStay > 0) {
        SPDLOG_INFO("Flux {} moves {} units of state ({:.0f}us of work) of "
                    "{:.0f}us of state excess to move, load here {:.2f}; {} "
                    "units fit no cover target and stay",
                    thisHost,
                    unitsPicked,
                    movedUs,
                    goalUs,
                    loadNow,
                    unitsStay);
    }

    // ---- Merges the planner advised: only in a calm round ----
    //
    // Every unit of the operator held here goes to the advised worker, which
    // holds most of it. Only when this worker was not busy the last round --
    // performance first: a merge is never worth delaying a busy worker --
    // and moves no units this round to offload its state excess, as the
    // planner advised it; and only once per piece of advice.
    std::map<std::string, std::string> mergeTo;
    {
        std::lock_guard<std::mutex> lock(fluxMergeMx);
        mergeTo = std::move(fluxMergeAdvice);
        fluxMergeAdvice.clear();
    }
    bool calm = !busy && goalUs <= 0;
    if (decentralScheduler.fluxStatePinned()) {
        mergeTo.clear();
    }
    if (!mergeTo.empty() && calm) {
        std::set<std::string> held;
        {
            faabric::util::SharedLock lock(fluxKnownUnitsMx);
            held = fluxKnownUnits;
        }
        for (const auto& [userFunc, target] : mergeTo) {
            if (target == thisHost) {
                continue;
            }
            std::vector<std::string> units;
            for (const auto& unitKey : held) {
                auto [userFuncPar, shardId] =
                  StateAwareScheduler::splitFluxUnitKey(unitKey);
                if (operatorOf(userFuncPar) != userFunc ||
                    (shardId < 0 && isStateless(userFuncPar))) {
                    continue;
                }
                {
                    faabric::util::SharedLock lock(fluxMigrationMx);
                    if (fluxMigratingUnits.contains(unitKey) ||
                        fluxMovedUnits.contains(unitKey)) {
                        continue;
                    }
                }
                units.push_back(unitKey);
            }
            if (units.empty()) {
                continue;
            }
            SPDLOG_INFO("Flux {} merges {} units of {} onto {} as advised",
                        thisHost,
                        units.size(),
                        userFunc,
                        target);
            auto& shipment = shipments[target];
            shipment.units.insert(
              shipment.units.end(), units.begin(), units.end());
            shipment.operators.insert(userFunc);
            shipment.merge = true;
        }
    } else if (!mergeTo.empty()) {
        SPDLOG_DEBUG("Flux {} defers {} advised merges: it is busy or "
                     "offloads state excess this round",
                     thisHost,
                     mergeTo.size());
    }

    int64_t decideEndNs = faabric::util::getCpuTimeNano();
    if (decideStartNs >= 0 && decideEndNs >= decideStartNs) {
        fluxOverhead.rebalanceCpuNs.fetch_add(decideEndNs - decideStartNs,
                                              std::memory_order_relaxed);
    }
    fluxOverhead.rebalanceRounds.fetch_add(1, std::memory_order_relaxed);

    // ---- One hand-over per target ----
    int unitsMoved = 0;
    int statelessMoved = 0;
    int targetsUsed = 0;
    for (auto& [target, shipment] : shipments) {
        std::vector<std::pair<std::string, int>> stateless(
          shipment.stateless.begin(), shipment.stateless.end());
        int64_t startUs = faabric::util::getGlobalClock().epochMicros();
        auto handover = migrateToWorkerFlux(target, shipment.units, stateless);
        if (handover.units == 0 && handover.statelessRequests == 0) {
            continue;
        }
        // The target's reply says what room it has left; without one, take
        // off what was sent.
        if (handover.hasRoom) {
            decentralScheduler.noteFluxRoom(target, handover.room);
        } else {
            decentralScheduler.drawFluxRoom(target, shipment.workUs);
        }
        double tookUs = static_cast<double>(
          faabric::util::getGlobalClock().epochMicros() - startUs);
        fluxCounters.migrateUs.fetch_add(static_cast<int64_t>(tookUs),
                                         std::memory_order_relaxed);
        double previousCostUs = fluxMigrationCostUs.load();
        fluxMigrationCostUs =
          previousCostUs <= 0 ? tookUs : 0.7 * previousCostUs + 0.3 * tookUs;
        if (handover.units > 0) {
            (shipment.merge ? fluxCounters.mergeUnits : fluxCounters.splitUnits)
              .fetch_add(handover.units, std::memory_order_relaxed);
        }
        fluxOverhead.handovers.fetch_add(1, std::memory_order_relaxed);
        fluxOverhead.prepareUs.fetch_add(handover.prepareUs,
                                         std::memory_order_relaxed);
        fluxOverhead.waitUs.fetch_add(handover.waitUs,
                                      std::memory_order_relaxed);
        fluxOverhead.packUs.fetch_add(handover.packUs,
                                      std::memory_order_relaxed);
        fluxOverhead.sendUs.fetch_add(handover.sendUs,
                                      std::memory_order_relaxed);
        fluxOverhead.flipUs.fetch_add(handover.flipUs,
                                      std::memory_order_relaxed);
        fluxOverhead.forwardUs.fetch_add(handover.forwardUs,
                                         std::memory_order_relaxed);
        fluxOverhead.parkedRequests.fetch_add(handover.parked,
                                              std::memory_order_relaxed);
        SPDLOG_INFO("Flux {} handed {} units ({} state bytes, {} queued "
                    "requests) and {} stateless requests to {} in {:.1f} ms "
                    "({}, {} bytes sent): prepare {} / wait {} / pack {} / "
                    "send {} / flip {} / forward {} us, {} parked",
                    thisHost,
                    handover.units,
                    handover.stateBytes,
                    handover.queuedRequests,
                    handover.statelessRequests,
                    target,
                    tookUs / 1000,
                    shipment.merge ? "merge" : "split",
                    handover.sentBytes,
                    handover.prepareUs,
                    handover.waitUs,
                    handover.packUs,
                    handover.sendUs,
                    handover.flipUs,
                    handover.forwardUs,
                    handover.parked);

        unitsMoved += handover.units;
        statelessMoved += handover.statelessRequests;
        targetsUsed++;
    }

    if (unitsMoved > 0 || statelessMoved > 0) {
        SPDLOG_INFO("Flux {} rebalanced: moved {} units of state and {} "
                    "stateless requests to {} advised workers",
                    thisHost,
                    unitsMoved,
                    statelessMoved,
                    targetsUsed);
    }

    // What was given for the backlog and not moved is room like any other
    // for the rest of the period.
    decentralScheduler.releaseFluxCover();

    // The stateless requests set aside: the first of them now.
    spillStatelessFlux();
}

// ModeFlux: whether a queued stateless request was handed over already --
// only hand-overs count a stateless request forwarded. Moved once, it is
// moved no more (spillStatelessFlux).
static bool fluxMovedBefore(const faabric::Message& msg)
{
    return msg.forwardcount() > 0;
}

void Scheduler::spillStatelessFlux()
{
    // Ablated rebalancing, all of it or that of stateless requests, moves
    // nothing; nor does Pheromone's, with Flux's state or not, which routes
    // stateless requests its own way.
    if (scheduleMode != faabric::batch_scheduler::ModeFlux ||
        decentralScheduler.isPheromone() ||
        decentralScheduler.fluxDisabled(
          StateAwareScheduler::kFluxDisableRebalance) ||
        decentralScheduler.fluxDisabled(
          StateAwareScheduler::kFluxDisableStatelessRebalance)) {
        return;
    }
    // Where routing sends: its spares, then the rest -- never its cover
    // targets, which take its units. Their room over the round as last
    // known, less what was given to cover this worker's state excess and
    // not taken yet.
    auto advice = decentralScheduler.getFluxAdvice();
    size_t coverEnd =
      std::min(advice.preference.size(),
               static_cast<size_t>(std::max(0, advice.coverTargets)));
    std::vector<std::string> targets;
    for (size_t i = coverEnd; i < advice.preference.size(); i++) {
        if (advice.preference[i] != thisHost) {
            targets.push_back(advice.preference[i]);
        }
    }
    if (targets.empty()) {
        return;
    }
    std::map<std::string, double> roundRoomUs;
    for (const auto& ip : targets) {
        auto roomIt = advice.roomUs.find(ip);
        auto coverIt = advice.coverUs.find(ip);
        roundRoomUs[ip] =
          (roomIt == advice.roomUs.end() ? 0.0 : roomIt->second) -
          (coverIt == advice.coverUs.end() ? 0.0 : coverIt->second);
    }
    using OrderKey = faabric::util::BatchQueue::OrderKey;

    // What is queued here past what would start within the admission window
    // delta: past what the spare slots -- those the stateful work bound to
    // arrive leaves -- get through in delta, none if busy. Only that is
    // worth moving.
    auto workerWork = fluxWorkerWorkOf();
    double tauUs = decentralScheduler.fluxAdmitWaitUs();
    double scale = decentralScheduler.fluxInputRateScale();
    bool busy = fluxBusyLastPeriod.load(std::memory_order_relaxed);
    double spareSlots =
      busy ? 0.0
           : fluxCapacitySlotsNow() - scale * workerWork.pinnedUsPerSec / 1e6;
    double queuedUs = workerWork.queuedUs;
    double goalUs = std::min(workerWork.statelessQueuedUs,
                             queuedUs - std::max(0.0, spareSlots) * tauUs);
    if (goalUs <= 0) {
        return;
    }

    auto snapshot = decentralScheduler.getClusterSnapshot();
    auto loads = snapshotFluxParidxLoads();
    auto slotTimeOf = [&](const std::string& userFuncPar) {
        auto it = loads.find(fluxFuncParStrOf(userFuncPar));
        if (it != loads.end() && it->second.slotTimeUs > 0) {
            return it->second.slotTimeUs;
        }
        return snapshot->slotTimeOf(userFuncPar);
    };

    // The stateless queues' tails: requests start here oldest input first,
    // so the youngest over all of them go first -- those that would start
    // here last -- of those not moved before. Per queue as many keys as
    // could meet the goal on their own.
    struct StatelessTail
    {
        std::string userFuncPar;
        std::string userFunc;
        double requestUs;
        std::vector<OrderKey> keys;
        size_t next = 0;
    };
    std::vector<StatelessTail> tails;
    {
        // Queues are only ever erased by reset(), which stops this thread
        // first, so the pointers outlive the lock.
        faabric::util::SharedLock lock(waitingQueuesMx);
        for (const auto& [userFuncPar, queue] : waitingQueues) {
            auto [user, func, parStr] =
              faabric::util::splitUserFuncPar(userFuncPar);
            std::string userFunc = user + "_" + func;
            auto node = decentralScheduler.lookupNode(userFunc);
            if (node != nullptr &&
                node->type != faabric::batch_scheduler::NodeType::STATELESS) {
                continue;
            }
            int depth = queue->getMessagesCount();
            double slotTimeUs = slotTimeOf(userFuncPar);
            if (depth == 0 || slotTimeUs <= 0) {
                continue;
            }
            double requestUs = slotTimeUs + snapshot->downstreamOf(userFunc);
            int most =
              std::min({ depth,
                         fluxMigrateRequests,
                         static_cast<int>(std::ceil(goalUs / requestUs)) });
            auto keys = queue->tailKeys(most, fluxMovedBefore);
            if (!keys.empty()) {
                tails.push_back(
                  { userFuncPar, userFunc, requestUs, std::move(keys), 0 });
            }
        }
    }
    auto startsLater = [&tails](size_t a, size_t b) {
        return tails[a].keys[tails[a].next] < tails[b].keys[tails[b].next];
    };
    std::priority_queue<size_t, std::vector<size_t>, decltype(startsLater)>
      youngest(startsLater);
    for (size_t i = 0; i < tails.size(); i++) {
        youngest.push(i);
    }

    // Where each goes, as routing would send it afresh: to a spare, then
    // one of the rest, that would start it within delta and get through it
    // this round, by the placement rule for its operator -- most of it
    // there, warm executors, most room -- and if none would, to the one
    // that would start it soonest (fluxClearUs), with room for it over the
    // round, if sooner than here. A request that goes nowhere stays, and so
    // do the rest of its queue, all alike.
    std::map<std::string, StateAwareScheduler::FluxAdmit> admits;
    for (const auto& ip : targets) {
        admits[ip] = decentralScheduler.fluxAdmitNow(ip);
    }
    auto leftOf = [&roundRoomUs](const std::string& ip) {
        auto it = roundRoomUs.find(ip);
        return it == roundRoomUs.end() ? 0.0 : it->second;
    };
    bool affinity = !decentralScheduler.fluxDisabled(
      StateAwareScheduler::kFluxDisableAffinity);
    std::map<std::string, std::map<std::string, int>> sendCounts;
    std::map<std::string, std::map<std::string, int>> sentOps;
    std::map<std::string, double> sendUs;
    while (!youngest.empty() && goalUs > 0) {
        size_t i = youngest.top();
        youngest.pop();
        auto& tail = tails[i];
        double workUs = tail.requestUs;
        auto roomOf = [&](const std::string& ip, int tier) {
            (void)tier;
            return std::min(leftOf(ip), admits[ip].roomUs);
        };
        auto presenceOf = [&](const std::string& ip) {
            int presence = snapshot->presenceOf(ip, tail.userFunc);
            auto targetIt = sentOps.find(ip);
            if (targetIt != sentOps.end()) {
                auto it = targetIt->second.find(tail.userFunc);
                if (it != targetIt->second.end()) {
                    presence += it->second;
                }
            }
            return presence;
        };
        auto warmOf = [&](const std::string& ip) {
            return snapshot->runs(ip, tail.userFunc);
        };
        std::string target =
          StateAwareScheduler::pickAdvisedTargetFlux(advice.preference,
                                                     advice.coverTargets,
                                                     advice.spareTargets,
                                                     /*cover=*/false,
                                                     workUs,
                                                     affinity,
                                                     roomOf,
                                                     presenceOf,
                                                     warmOf);
        if (target.empty()) {
            // Here it would start once all queued here is through.
            double soonestUs =
              StateAwareScheduler::fluxClearUs(queuedUs, spareSlots, 0);
            for (const auto& ip : targets) {
                if (leftOf(ip) < workUs) {
                    continue;
                }
                const auto& admit = admits[ip];
                double clearUs = StateAwareScheduler::fluxClearUs(
                  admit, admit.roomUs, tauUs, workUs);
                if (clearUs < soonestUs) {
                    soonestUs = clearUs;
                    target = ip;
                }
            }
        }
        if (target.empty()) {
            continue;
        }
        sendCounts[target][tail.userFuncPar]++;
        sentOps[target][tail.userFunc]++;
        sendUs[target] += workUs;
        roundRoomUs[target] -= workUs;
        admits[target].roomUs -= workUs;
        queuedUs -= workUs;
        goalUs -= workUs;
        if (++tail.next < tail.keys.size()) {
            youngest.push(i);
        }
    }

    // One hand-over per target, stateless requests only: off the back of
    // their queues, as many as chosen.
    for (const auto& [target, counts] : sendCounts) {
        std::vector<std::pair<std::string, int>> stateless(counts.begin(),
                                                           counts.end());
        int planned = 0;
        for (const auto& [userFuncPar, n] : stateless) {
            planned += n;
        }
        int64_t startUs = faabric::util::getGlobalClock().epochMicros();
        auto handover = migrateToWorkerFlux(target, {}, stateless);
        double plannedUs = sendUs[target];
        double movedUs = planned > 0 ? plannedUs * handover.statelessRequests /
                                         static_cast<double>(planned)
                                     : 0.0;
        if (handover.statelessRequests == 0) {
            continue;
        }
        if (handover.hasRoom) {
            decentralScheduler.noteFluxRoom(target, handover.room);
        } else {
            decentralScheduler.drawFluxRoom(target, movedUs);
            decentralScheduler.drawFluxAdmit(target, movedUs);
        }
        fluxCounters.migrateUs.fetch_add(
          faabric::util::getGlobalClock().epochMicros() - startUs,
          std::memory_order_relaxed);
        fluxSpillRequests += handover.statelessRequests;
        SPDLOG_DEBUG("Flux {} hands {} queued stateless requests ({:.0f}us "
                     "of work) to {}",
                     thisHost,
                     handover.statelessRequests,
                     movedUs,
                     target);
    }
}

Scheduler::FluxHandover Scheduler::migrateToWorkerFlux(
  const std::string& target,
  const std::vector<std::string>& units,
  const std::vector<std::pair<std::string, int>>& stateless)
{
    struct FluxUnitMove
    {
        std::string unitKey;
        std::string userFuncPar;
        // -1 for a whole paridx.
        int shardId;
        std::string user;
        std::string func;
        int parIdx;
        int64_t epoch;
        std::unique_ptr<faabric::util::FullLock> lock;
    };

    // Wall time at the start of each phase, for FluxOverheadStats.
    auto nowUs = []() { return faabric::util::getGlobalClock().epochMicros(); };
    int64_t prepareAtUs = nowUs();

    // 1. Keep only the units Redis says we own, and read their epochs: the
    // move publishes epoch + 1, and the receiver needs it before the flip.
    redis::Redis& redis = redis::Redis::getState();
    std::vector<FluxUnitMove> moves;
    for (const auto& unitKey : units) {
        auto [userFuncPar, shardId] =
          StateAwareScheduler::splitFluxUnitKey(unitKey);
        auto [user, func, parStr] =
          faabric::util::splitUserFuncPar(userFuncPar);
        auto node = decentralScheduler.lookupNode(user + "_" + func);
        if (node == nullptr ||
            node->type == faabric::batch_scheduler::NodeType::STATELESS ||
            StateAwareScheduler::fluxIsPartitioned(*node) != (shardId >= 0)) {
            continue;
        }

        std::string owner =
          faabric::util::bytesToString(redis.get(fluxOwnerKey(unitKey)));
        if (owner != thisHost) {
            SPDLOG_WARN("Flux {} does not own {} (owner {}), not moving it",
                        thisHost,
                        unitKey,
                        owner);
            continue;
        }
        int64_t epoch = 0;
        auto epochBytes = redis.get(fluxEpochKey(unitKey));
        if (!epochBytes.empty()) {
            epoch = std::stoll(faabric::util::bytesToString(epochBytes));
        }

        FluxUnitMove move;
        move.unitKey = unitKey;
        move.userFuncPar = userFuncPar;
        move.shardId = shardId;
        move.user = user;
        move.func = func;
        move.parIdx = std::stoi(parStr);
        move.epoch = epoch;
        moves.push_back(std::move(move));
    }

    // 2. Freeze them all first: from here their requests are parked, not
    // queued, and no new batch touching them is dispatched.
    int64_t waitAtUs = nowUs();
    {
        faabric::util::FullLock lock(fluxMigrationMx);
        std::erase_if(moves, [this](const FluxUnitMove& m) {
            if (fluxMigratingUnits.contains(m.unitKey) ||
                fluxMovedUnits.contains(m.unitKey)) {
                return true;
            }
            fluxMigratingUnits.insert(m.unitKey);
            fluxRouteRecords.fetch_add(1, std::memory_order_release);
            return false;
        });
    }

    // 3. Wait out every batch already running against each unit. Each holds
    // its units' locks shared until it has finished, so a function that has
    // read-and-locked its state gets to write it back before we snapshot.
    // Dispatchers only ever try-lock, so holding one unit while waiting for
    // the next cannot deadlock.
    for (auto& move : moves) {
        move.lock = std::make_unique<faabric::util::FullLock>(
          *getFluxUnitLock(move.unitKey));
    }

    // 4. Pack every unit's state and waiting requests, then the stateless
    // requests.
    int64_t packAtUs = nowUs();
    auto& state = faabric::state::getGlobalState();
    faabric::FluxShardMigrationRequest req;
    req.set_sourcehost(thisHost);
    auto* batch = req.mutable_messagebatch();
    batch->set_invokehost(thisHost);

    auto takeFromQueue =
      [this, batch](
        const std::string& userFuncPar,
        const std::function<std::vector<std::unique_ptr<faabric::Message>>(
          faabric::util::BatchQueue&)>& take) -> int {
        std::vector<std::unique_ptr<faabric::Message>> taken;
        {
            faabric::util::SharedLock lock(waitingQueuesMx);
            auto it = waitingQueues.find(userFuncPar);
            if (it == waitingQueues.end()) {
                return 0;
            }
            taken = take(*it->second);
        }
        for (auto& msg : taken) {
            batch->add_messages()->Swap(msg.get());
        }
        return static_cast<int>(taken.size());
    };

    int unitRequests = 0;
    size_t stateBytes = 0;
    // With access_state_remote the state already lives in Redis, and state
    // never materialised here has nothing to carry.
    bool carryState = !state.accessRemote;

    // Whole paridx: the state and the queue go as they are.
    for (auto& move : moves) {
        if (move.shardId >= 0) {
            continue;
        }
        auto* unitState = req.add_shards();
        unitState->set_user(move.user);
        unitState->set_function(move.func);
        unitState->set_parallelismid(move.parIdx);
        unitState->set_shardid(-1);
        unitState->set_ispartitioned(false);
        unitState->set_epoch(move.epoch + 1);
        if (carryState && state.hasFS(move.user, move.func, move.parIdx)) {
            auto bytes = state.snapshotFS(move.user, move.func, move.parIdx);
            unitState->set_hasstate(true);
            unitState->set_serializedstate(bytes.data(), bytes.size());
            stateBytes += bytes.size();
        }
        unitRequests +=
          takeFromQueue(move.userFuncPar, [](faabric::util::BatchQueue& q) {
              return q.drainMessages();
          });
    }

    // Shards: cut out of their paridx, one pass per paridx for the keys and
    // one for the requests.
    std::map<std::string, std::set<int>> shardsByParidx;
    std::map<std::string, const FluxUnitMove*> paridxOf;
    for (const auto& move : moves) {
        if (move.shardId >= 0) {
            shardsByParidx[move.userFuncPar].insert(move.shardId);
            paridxOf[move.userFuncPar] = &move;
        }
    }
    for (const auto& [userFuncPar, shards] : shardsByParidx) {
        const FluxUnitMove& any = *paridxOf.at(userFuncPar);
        std::string userFunc = any.user + "_" + any.func;

        std::map<int, std::vector<uint8_t>> snapshots;
        if (carryState && state.hasFS(any.user, any.func, any.parIdx)) {
            snapshots = state.snapshotShards(
              any.user,
              any.func,
              any.parIdx,
              decentralScheduler.fluxShardOfKeyFn(userFunc),
              shards);
        }
        for (const auto& move : moves) {
            if (move.userFuncPar != userFuncPar || move.shardId < 0) {
                continue;
            }
            auto* unitState = req.add_shards();
            unitState->set_user(move.user);
            unitState->set_function(move.func);
            unitState->set_parallelismid(move.parIdx);
            unitState->set_shardid(move.shardId);
            unitState->set_ispartitioned(true);
            unitState->set_epoch(move.epoch + 1);
            auto snapIt = snapshots.find(move.shardId);
            if (snapIt != snapshots.end()) {
                unitState->set_hasstate(true);
                unitState->set_serializedstate(snapIt->second.data(),
                                               snapIt->second.size());
                stateBytes += snapIt->second.size();
            }
        }

        unitRequests +=
          takeFromQueue(userFuncPar, [&shards](faabric::util::BatchQueue& q) {
              return q.takeIf([&shards](const faabric::Message& m) {
                  return m.messagetype() == 2 && shards.contains(m.shardid());
              });
          });
    }

    int statelessRequests = 0;
    std::map<std::string, int> statelessTaken;
    for (const auto& [userFuncPar, count] : stateless) {
        int n =
          takeFromQueue(userFuncPar, [count](faabric::util::BatchQueue& q) {
              // The last to start here: what would wait longest for it, of
              // those not moved before.
              return q.takeLast(count, fluxMovedBefore);
          });
        if (n > 0) {
            statelessTaken[userFuncPar] = n;
            statelessRequests += n;
        }
    }

    if (moves.empty() && statelessRequests == 0) {
        return {};
    }

    // Every request in the hand-over goes on to another worker once more.
    for (auto& msg : *batch->mutable_messages()) {
        countForward(msg);
    }

    // 5. Hand it all over. Until the flip below, Redis still names us for
    // every unit, so nothing new is routed to the target before the state
    // has arrived.
    int64_t sendAtUs = nowUs();
    bool installed = false;
    faabric::FluxRoom targetRoom;
    try {
        targetRoom =
          faabric::scheduler::getFunctionCallClient(target)->migrateShardFlux(
            req);
        installed = true;
    } catch (const std::exception& e) {
        SPDLOG_ERROR("Flux could not hand {} units and {} stateless requests "
                     "to {}: {}",
                     moves.size(),
                     statelessRequests,
                     target,
                     e.what());
    }

    auto collectParked = [this, &moves]() {
        std::list<std::unique_ptr<faabric::Message>> parked;
        for (const auto& move : moves) {
            auto pendingIt = fluxPendingMsgs.find(move.unitKey);
            if (pendingIt == fluxPendingMsgs.end()) {
                continue;
            }
            for (auto& msg : pendingIt->second) {
                parked.push_back(std::move(msg));
            }
            fluxPendingMsgs.erase(pendingIt);
        }
        return parked;
    };

    if (!installed) {
        // Nothing changed hands. Unfreeze every unit and put every request
        // back in the queue it came from.
        std::list<std::unique_ptr<faabric::Message>> parked;
        {
            faabric::util::FullLock lock(fluxMigrationMx);
            for (const auto& move : moves) {
                fluxMigratingUnits.erase(move.unitKey);
                fluxRouteRecords.fetch_sub(1, std::memory_order_release);
            }
            parked = collectParked();
        }
        std::set<std::string> requeued;
        {
            // These were accounted for when they were first queued, so they
            // go straight back into their queues.
            faabric::util::SharedLock lock(waitingQueuesMx);
            for (auto& msg : *batch->mutable_messages()) {
                auto it =
                  waitingQueues.find(faabric::util::getUserFuncPar(msg));
                if (it == waitingQueues.end()) {
                    continue;
                }
                requeued.insert(it->first);
                // It never left.
                msg.set_forwardcount(msg.forwardcount() - 1);
                auto msgPtr = std::make_unique<faabric::Message>();
                msgPtr->Swap(&msg);
                it->second->addMessage(std::move(msgPtr));
            }
        }
        for (auto& move : moves) {
            move.lock.reset();
        }
        // The units are unfrozen and their requests are back: dispatch them.
        for (const auto& userFuncPar : requeued) {
            markDispatchPending(userFuncPar);
        }
        for (const auto& move : moves) {
            markDispatchPending(move.userFuncPar);
        }
        if (!parked.empty()) {
            enqueueMessageBatch(std::move(parked), thisHost);
        }
        fluxCounters.failed.fetch_add(1, std::memory_order_relaxed);
        return {};
    }

    // 6. Flip every owner at once. Only the owner moves a unit, so the checks
    // in the script can only fail if something outside Flux rewrote a key.
    int64_t flipAtUs = nowUs();
    std::vector<redis::Redis::OwnerTransfer> transfers;
    for (const auto& move : moves) {
        transfers.push_back({ fluxOwnerKey(move.unitKey),
                              fluxEpochKey(move.unitKey),
                              move.epoch });
    }
    bool flipped = false;
    try {
        flipped = redis.transferOwners(transfers, thisHost, target);
    } catch (const std::exception& e) {
        SPDLOG_ERROR(
          "Flux could not flip owners of {} units: {}", moves.size(), e.what());
    }
    if (!flipped && !moves.empty()) {
        // The target holds the state and the requests now, so it is the owner
        // in every way but the Redis record. Keep going rather than end up
        // with the units in two places.
        SPDLOG_ERROR("Flux owner flip of {} units ({} -> {}) was refused; "
                     "Redis no longer matches their location",
                     moves.size(),
                     thisHost,
                     target);
    }

    // 7. Leave a forwarding record for every unit, and hand over whatever
    // was parked while we were busy. From here their requests are forwarded.
    int64_t forwardAtUs = nowUs();
    std::list<std::unique_ptr<faabric::Message>> parked;
    uint64_t round = fluxRebalanceRound.load(std::memory_order_relaxed);
    {
        faabric::util::FullLock lock(fluxMigrationMx);
        for (const auto& move : moves) {
            fluxMigratingUnits.erase(move.unitKey);
            faabric::ShardMove record;
            record.set_userfuncpar(move.userFuncPar);
            record.set_shardid(move.shardId);
            record.set_host(target);
            record.set_epoch(move.epoch + 1);
            // One record swapped for another: fluxRouteRecords is unchanged.
            fluxMovedUnits[move.unitKey] = std::move(record);
            fluxMovedRound[move.unitKey] = round;
            fluxMovedOutAtUs[move.unitKey] =
              faabric::util::getGlobalClock().epochMicros();
        }
        parked = collectParked();
    }

    // Drop the state that left: a whole paridx goes, a shard's keys are cut
    // out of the paridx, which stays for the shards still here.
    for (const auto& move : moves) {
        decentralScheduler.updateStateHostFlux(
          move.unitKey, target, move.epoch + 1);
        if (move.shardId < 0 && carryState &&
            state.hasFS(move.user, move.func, move.parIdx)) {
            state.deleteFS(move.user, move.func, move.parIdx);
        }
    }
    for (const auto& [userFuncPar, shards] : shardsByParidx) {
        const FluxUnitMove& any = *paridxOf.at(userFuncPar);
        std::string userFunc = any.user + "_" + any.func;
        if (carryState && state.hasFS(any.user, any.func, any.parIdx)) {
            state.eraseShards(any.user,
                              any.func,
                              any.parIdx,
                              decentralScheduler.fluxShardOfKeyFn(userFunc),
                              shards);
        }
    }
    {
        faabric::util::FullLock lock(fluxKnownUnitsMx);
        for (const auto& move : moves) {
            fluxKnownUnits.erase(move.unitKey);
        }
    }
    {
        // Their load is the target's now.
        std::lock_guard<std::mutex> lock(fluxParidxRunMx);
        for (const auto& move : moves) {
            fluxUnitRates.erase(move.unitKey);
        }
    }
    for (auto& move : moves) {
        move.lock.reset();
    }

    size_t nParked = parked.size();
    if (!parked.empty()) {
        for (auto& msg : parked) {
            countForward(*msg);
        }
        faabric::scheduler::getFunctionCallClient(target)
          ->executeFunctionsBatch(std::move(parked));
    }

    fluxCounters.handovers.fetch_add(1, std::memory_order_relaxed);
    fluxCounters.outUnits.fetch_add(static_cast<int64_t>(moves.size()),
                                    std::memory_order_relaxed);
    fluxCounters.outStateReqs.fetch_add(
      unitRequests + static_cast<int64_t>(nParked), std::memory_order_relaxed);
    fluxCounters.outStateless.fetch_add(statelessRequests,
                                        std::memory_order_relaxed);
    fluxCounters.outStateBytes.fetch_add(static_cast<int64_t>(stateBytes),
                                         std::memory_order_relaxed);

    for (const auto& [userFuncPar, n] : statelessTaken) {
        runtimeStats.instanceGenerate(userFuncPar, target, n);
    }

    SPDLOG_INFO("Flux moved {} units ({} state bytes, {} queued + {} parked "
                "requests) and {} stateless requests {} -> {}",
                moves.size(),
                stateBytes,
                unitRequests,
                nParked,
                statelessRequests,
                thisHost,
                target);
    FluxHandover handover;
    handover.hasRoom = installed;
    handover.room = targetRoom;
    handover.units = static_cast<int>(moves.size());
    handover.statelessRequests = statelessRequests;
    handover.stateBytes = stateBytes;
    handover.prepareUs = waitAtUs - prepareAtUs;
    handover.waitUs = packAtUs - waitAtUs;
    handover.packUs = sendAtUs - packAtUs;
    handover.sendUs = flipAtUs - sendAtUs;
    handover.flipUs = forwardAtUs - flipAtUs;
    handover.forwardUs = nowUs() - forwardAtUs;
    handover.parked = static_cast<int64_t>(nParked);
    // Taken after the phases, so it adds to none of them.
    handover.queuedRequests = unitRequests;
    handover.sentBytes = req.ByteSizeLong();
    return handover;
}

void Scheduler::receiveShardFlux(faabric::FluxShardMigrationRequest& req)
{
    auto& state = faabric::state::getGlobalState();

    for (const auto& unitState : req.shards()) {
        std::string userFuncPar = unitState.user() + "_" +
                                  unitState.function() + "_" +
                                  std::to_string(unitState.parallelismid());
        std::string unitKey =
          StateAwareScheduler::fluxUnitKey(userFuncPar, unitState.shardid());

        // Install even an empty unit: requests may already be on their way,
        // and admitMessageFlux will not take them because Redis still names
        // the sender until it flips the owner.
        if (!state.accessRemote) {
            const std::string& data = unitState.serializedstate();
            std::vector<uint8_t> bytes(data.begin(), data.end());
            if (unitState.shardid() < 0) {
                state.installMigratedFS(unitState.user(),
                                        unitState.function(),
                                        unitState.parallelismid(),
                                        unitState.ispartitioned(),
                                        bytes);
            } else {
                state.mergeMigratedShard(unitState.user(),
                                         unitState.function(),
                                         unitState.parallelismid(),
                                         bytes);
            }
        }
        {
            faabric::util::FullLock lock(fluxKnownUnitsMx);
            fluxKnownUnits.insert(unitKey);
        }
        {
            faabric::util::FullLock lock(fluxMigrationMx);
            // The unit may be coming back to a worker that once handed it
            // off -- a ping-pong if it left only just now.
            if (fluxMovedUnits.erase(unitKey) > 0) {
                fluxRouteRecords.fetch_sub(1, std::memory_order_release);
            }
            fluxMovedRound.erase(unitKey);
            auto leftIt = fluxMovedOutAtUs.find(unitKey);
            if (leftIt != fluxMovedOutAtUs.end()) {
                int64_t awayUs = faabric::util::getGlobalClock().epochMicros() -
                                 leftIt->second;
                if (awayUs <=
                    StateAwareScheduler::fluxRemigrationWindowSec() * 1e6) {
                    fluxCounters.remigrations.fetch_add(
                      1, std::memory_order_relaxed);
                }
                fluxMovedOutAtUs.erase(leftIt);
            }
        }
        decentralScheduler.updateStateHostFlux(
          unitKey, thisHost, unitState.epoch());
    }

    fluxCounters.inUnits.fetch_add(req.shards_size(),
                                   std::memory_order_relaxed);
    for (const auto& unitState : req.shards()) {
        fluxCounters.inStateBytes.fetch_add(
          static_cast<int64_t>(unitState.serializedstate().size()),
          std::memory_order_relaxed);
    }
    for (const auto& msg : req.messagebatch().messages()) {
        auto& counter = msg.messagetype() == 0 ? fluxCounters.inStateless
                                               : fluxCounters.inStateReqs;
        counter.fetch_add(1, std::memory_order_relaxed);
    }

    SPDLOG_INFO("Flux took over {} units and {} requests from {}",
                req.shards_size(),
                req.messagebatch().messages_size(),
                req.sourcehost());

    // Only after every unit is installed: the requests may address any of
    // them.
    if (req.messagebatch().messages_size() > 0) {
        auto batch = std::make_unique<faabric::MessageBatch>();
        batch->Swap(req.mutable_messagebatch());
        enqueueMessageBatch(std::move(batch));
    }
}

void Scheduler::createLocalState(
  const std::map<std::string, faabric::batch_scheduler::FunctionStateInfo>&
    statesInfo)
{
    auto& stateServer = faabric::state::getGlobalState();
    stateServer.clearFS();
    for (const auto& [stateKey, stateInfo] : statesInfo) {
        for (const auto& [id, ip] : stateInfo.stateHost) {
            if (ip != thisHost) {
                continue;
            }
            auto [user, func] = faabric::util::splitUserFunc(stateKey);
            bool isPartitionable =
              stateInfo.partitionBy != "" && stateInfo.partitionBy != "None";
            stateServer.createFS(user, func, id, isPartitionable);
        }
    }
}

// MAP <HOST, function parallelism, serialized state>
std::map<std::string, std::map<std::string, std::vector<uint8_t>>>
Scheduler::packState(
  const std::map<std::string, faabric::batch_scheduler::FunctionStateInfo>&
    statesInfo)
{
    SPDLOG_DEBUG("Packing state for migration");
    // Migrate the state according to new scheduling decision.
    auto& stateServer = faabric::state::getGlobalState();
    auto& hashRings = decentralScheduler.getStateHashRing();
    auto migrationStatesMap = stateServer.redirectState(hashRings, statesInfo);
    return migrationStatesMap;
}

// MAP <HOST, message batch>
std::map<std::string, std::unique_ptr<faabric::MessageBatch>>
Scheduler::packMessage()
{
    SPDLOG_DEBUG("Packing messages for migration");
    std::map<std::string, std::unique_ptr<faabric::MessageBatch>>
      packedMessageMap;
    // Migrate the in-flight messages according to new scheduling decision.
    std::vector<std::unique_ptr<faabric::Message>> localMsgs;
    for (auto& [_, queuePtr] : waitingQueues) {
        auto messages = queuePtr->drainMessages();
        if (messages.empty()) {
            continue;
        }
        localMsgs.insert(localMsgs.end(),
                         std::make_move_iterator(messages.begin()),
                         std::make_move_iterator(messages.end()));
    }

    faabric::util::FullLock lock(scheduledMsgsMapMx);
    for (auto& [_, msgs] : scheduledMsgsMap) {
        for (auto& msg : msgs) {
            localMsgs.emplace_back(std::move(msg));
        }
    }
    scheduledMsgsMap.clear();
    lock.unlock();

    auto hosts =
      decentralScheduler.scheduleMessagesBatch(routableHosts(), localMsgs);

    for (size_t i = 0; i < localMsgs.size(); ++i) {
        const std::string& destinationHost = hosts[i];
        auto& msg = localMsgs[i];

        if (packedMessageMap.find(destinationHost) == packedMessageMap.end()) {
            packedMessageMap[destinationHost] =
              std::make_unique<faabric::MessageBatch>();
        }
        auto* newMsg = packedMessageMap[destinationHost]->add_messages();
        newMsg->Swap(msg.get());
    }

    return packedMessageMap;
}

void Scheduler::transferData(int migrationVersion,
                             StateMigrationMap stateMap,
                             MessageMigrationMap msgMap,
                             std::set<std::string> migrationDestinations)
{
    SPDLOG_INFO("Transferring data for migration version {}, number of "
                "destination hosts: {}",
                migrationVersion,
                migrationDestinations.size());
    // Prepare Message
    // Map <Destination host, StateMigrationRequest>
    std::map<std::string, std::shared_ptr<faabric::StateMigrationRequest>>
      migrationRequestMap;

    for (const auto& destHost : migrationDestinations) {
        migrationRequestMap[destHost] =
          std::make_shared<faabric::StateMigrationRequest>();
        migrationRequestMap[destHost]->set_sourcehost(thisHost);
        migrationRequestMap[destHost]->set_migrationversion(migrationVersion);
    }

    for (auto& [destHost, funcData] : stateMap) {
        if (migrationRequestMap.find(destHost) == migrationRequestMap.end()) {
            SPDLOG_ERROR("Destination host {} not in migrationRequestMap",
                         destHost);
            throw std::runtime_error(fmt::format(
              "Destination host {} not in migrationRequestMap", destHost));
        }
        auto& requestPtr = migrationRequestMap[destHost];
        for (auto& [funcPar, state] : funcData) {
            auto* migrateState = requestPtr->add_migratestates();
            migrateState->set_userfuncpar(funcPar);
            migrateState->set_serializedstate(state.data(), state.size());
        }
    }

    for (auto& [destHost, batchPtr] : msgMap) {
        if (!batchPtr)
            continue;
        auto& request = migrationRequestMap[destHost];
        request->set_allocated_messagebatch(batchPtr.release());
    }

    for (auto& [destHost, requestPtr] : migrationRequestMap) {
        if (destHost == thisHost) {
            processMigrationData(*requestPtr);
        } else {
            faabric::scheduler::getFunctionCallClient(destHost)->migrateStates(
              requestPtr);
        }
    }
}

void Scheduler::processMigrationData(const faabric::StateMigrationRequest& req)
{
    std::unique_lock<std::mutex> lock(migrationMx);

    const std::string& source = req.sourcehost();

    std::map<std::string, std::vector<uint8_t>> immiStates;
    for (const auto& stateEntry : req.migratestates()) {
        const std::string& key = stateEntry.userfuncpar();
        const std::string& data = stateEntry.serializedstate();
        std::vector<uint8_t> stateData(data.begin(), data.end());
        immiStates[key] = std::move(stateData);
    }
    this->storeMigrateState(std::move(immiStates));

    if (req.messagebatch().messages_size() > 0) {
        migratedMsgs.enqueue(
          std::make_unique<faabric::MessageBatch>(req.messagebatch()));
    }

    int migrationVersion = req.migrationversion();
    receivedMigrationSources[migrationVersion].insert(source);

    migrationCv.notify_all();
}

std::map<std::string, InstanceStatsResult> Scheduler::getRuntimeStats()
{
    return runtimeStats.getAllStats();
}

void Scheduler::updateStatelessDist(
  const std::map<std::string, std::map<std::string, int>>& sourceCountStats)
{
    // TODO - update the source.
    SPDLOG_DEBUG("Updating stateless distribution");
    faabric::util::FullLock rflock(reconfigMx);
    decentralScheduler.runtimeDistTune(sourceCountStats);
}

void Scheduler::setLocalPersistentState(
  const std::map<std::string, std::string>& kvMap)
{
    SPDLOG_DEBUG("Setting local persistent state");
    faabric::state::getGlobalState().writePersistentStateBatch(kvMap);
}

std::string Scheduler::getLocalPersistentState(std::string key)
{
    SPDLOG_DEBUG("Getting local persistent state for key: {}", key);
    return faabric::state::getGlobalState().readPersistentState(key);
}

void Scheduler::flushState()
{
    SPDLOG_INFO("Flushing state");
    faabric::state::getGlobalState().flushState();
}

// std::queue<std::tuple<double, double>> Scheduler::getCpuRecordHistory()
// {
//     return cpuRecordHistory;
// }

std::map<std::string, int> Scheduler::getMaxReplicasMap()
{
    faabric::util::SharedLock replicasLock(maxReplicasMx);
    return maxReplicasMap;
}

std::map<std::string, InstanceMetricsResult> Scheduler::getWorkerMetrics(
  bool isRuntime)
{
    return runtimeStats.getWorkerMetrics(isRuntime);
}

std::tuple<std::map<std::string, int>, double, double>
Scheduler::getStatsSnapshot()
{
    std::map<std::string, int> queueSizes;
    for (const auto& [userFuncPar, waitingBatch] : waitingQueues) {
        queueSizes[userFuncPar] = waitingBatch->getMessagesCount();
    }
    double runningExecutorsCount = getAverageExecutors();
    double lastCpu = getLastVmCpu();

    return { queueSizes, runningExecutorsCount, lastCpu };
}

std::map<std::string, int64_t> Scheduler::getQueueHeadAgesUs()
{
    std::map<std::string, int64_t> ages;
    int64_t nowUs = faabric::util::getGlobalClock().epochMicros();
    faabric::util::SharedLock lock(waitingQueuesMx);
    for (const auto& [userFuncPar, queue] : waitingQueues) {
        int64_t arrivalUs = queue->headInputArrivalTime();
        if (arrivalUs > 0) {
            ages[userFuncPar] = std::max<int64_t>(0, nowUs - arrivalUs);
        }
    }
    return ages;
}

void Scheduler::setClusterWorkerStats(
  std::map<std::string, faabric::WorkerStats>&& stats)
{
    decentralScheduler.setClusterWorkerStats(std::move(stats));
}

void Scheduler::cpuMonitorLoop()
{
    VmCpuData prevData = readVmCpuData();

    while (!stopCpuMonitor) {
        std::this_thread::sleep_for(std::chrono::seconds(1));

        if (stopCpuMonitor) {
            break;
        }

        VmCpuData currData = readVmCpuData();

        long long totalDiff = currData.totalTime - prevData.totalTime;
        long long idleDiff = currData.idleTime - prevData.idleTime;

        double currentCpuUsage = 0.0;
        if (totalDiff > 0) {
            currentCpuUsage = 100.0 *
                              static_cast<double>(totalDiff - idleDiff) /
                              static_cast<double>(totalDiff);
        }

        prevData = currData;

        faabric::util::FullLock lock(vmCpuHistoryMx);
        vmCpuHistory.push_back(currentCpuUsage);

        if (vmCpuHistory.size() > 60) {
            vmCpuHistory.pop_front();
        }
    }
}

double Scheduler::getLastVmCpu()
{
    faabric::util::SharedLock lock(vmCpuHistoryMx);
    if (vmCpuHistory.empty()) {
        return 0.0;
    }
    return vmCpuHistory.back();
}
}