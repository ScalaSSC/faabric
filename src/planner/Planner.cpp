#include <faabric/batch-scheduler/SchedulingDecision.h>
#include <faabric/planner/Planner.h>
#include <faabric/proto/faabric.pb.h>
#include <faabric/scheduler/FunctionCallClient.h>
#include <faabric/snapshot/SnapshotClient.h>
#include <faabric/state/FunctionStateClient.h>
#include <faabric/state/State.h>
#include <faabric/transport/PointToPointBroker.h>
#include <faabric/util/ParallelRunner.h>
#include <faabric/util/batch.h>
#include <faabric/util/clock.h>
#include <faabric/util/config.h>
#include <faabric/util/environment.h>
#include <faabric/util/func.h>
#include <faabric/util/gids.h>
#include <faabric/util/locks.h>
#include <faabric/util/logging.h>
#include <faabric/util/map.h>
#include <faabric/util/message.h>
#include <faabric/util/string_tools.h>
#include <faabric/util/timing.h>

#include <cmath>
#include <fstream>
#include <future>
#include <map>
#include <memory>
#include <rapidjson/document.h>
#include <rapidjson/prettywriter.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>
#include <functional>
#include <string>
#include <thread>
#include <vector>

namespace faabric::planner {

const std::string PLANNER_ENQUEUE_TIME_KEY = "planner_queue_time_key";

// How long an event-driven loop sleeps at most without being woken. Only a
// safety net against a missed wake-up: work is picked up when it arrives, not
// on this timer.
static constexpr auto SAFETY_WAKE = std::chrono::milliseconds(100);

#define CONTINUE_IF_OUTPUTTING                                                 \
    if (isOutputting) {                                                        \
        continue;                                                              \
    }
#define RETURN_IF_OUTPUTTING                                                   \
    if (isOutputting) {                                                        \
        return;                                                                \
    }

// ----------------------
// Static methods
// ----------------------

static faabric::batch_scheduler::HostMap convertToHostMap(
  std::map<std::string, std::shared_ptr<Host>> hostMapIn)
{
    faabric::batch_scheduler::HostMap hostMap;

    for (const auto& [ip, host] : hostMapIn) {
        hostMap[ip] = std::make_shared<faabric::batch_scheduler::HostState>(
          host->ip(), host->slots(), host->usedslots());
    }

    return hostMap;
}

// ----------------------
// Planner
// ----------------------

// Planner is used globally as a static variable. This constructor relies on
// the fact that C++ static variable's initialisation is thread-safe
Planner::Planner()
  : snapshotRegistry(faabric::snapshot::getSnapshotRegistry())
{
    // Note that we don't initialise the config in a separate method to prevent
    // that method from being called elsewhere in the codebase (as it would be
    // thread-unsafe)
    config.set_ip(faabric::util::getSystemConfig().endpointHost);
    config.set_hosttimeout(std::stoi(
      faabric::util::getEnvVar("PLANNER_HOST_KEEPALIVE_TIMEOUT", "5")));
    config.set_numthreadshttpserver(
      std::stoi(faabric::util::getEnvVar("PLANNER_HTTP_SERVER_THREADS", "20")));

    printConfig();

    // Register the information for parallelism scaling
    lastParallelismUpdate = faabric::util::getGlobalClock().epochMillis();
    parallelismUpdateInterval =
      faabric::util::getSystemConfig().parallelismUpdateInterval;
    isPreloadParallelism = faabric::util::getSystemConfig().preloadParallelism;

    dequeueScheduledMsgsThread =
      std::thread(&Planner::dequeueScheduledMsgs, this);

    updateRuntimeStatsThread = std::thread(&Planner::updateRuntimeStats, this);
    processWaitingQueueThread =
      std::thread(&Planner::processWaitingQueueLoop, this);
}

Planner::~Planner()
{
    // Stop the batch timer thread
    stopThreadTimer = true;
    inputWake.notify();
    scheduledWake.notify();
    if (dequeueScheduledMsgsThread.joinable()) {
        dequeueScheduledMsgsThread.join();
    }
    if (updateRuntimeStatsThread.joinable()) {
        updateRuntimeStatsThread.join();
    }
    if (processWaitingQueueThread.joinable()) {
        processWaitingQueueThread.join();
    }
}

PlannerConfig Planner::getConfig()
{
    return config;
}

void Planner::printConfig() const
{
    SPDLOG_INFO("--- Planner Conifg ---");
    SPDLOG_INFO("HOST_KEEP_ALIVE_TIMEOUT    {}", config.hosttimeout());
    SPDLOG_INFO("HTTP_SERVER_THREADS        {}", config.numthreadshttpserver());
}

bool Planner::reset()
{
    SPDLOG_INFO("Resetting planner");

    flushSchedulingState();

    flushExecutors();

    flushHosts();

    faabric::state::getGlobalState().resetPersistentLockState();
    faabric::state::getGlobalState().persistentLock = false;

    return true;
}

bool Planner::flush(faabric::planner::FlushType flushType)
{
    switch (flushType) {
        case faabric::planner::FlushType::Hosts:
            SPDLOG_INFO("Planner flushing available hosts state");
            flushHosts();
            return true;
        case faabric::planner::FlushType::Executors:
            SPDLOG_INFO("Planner flushing executors");
            flushExecutors();
            return true;
        case faabric::planner::FlushType::SchedulingState:
            SPDLOG_INFO("Planner flushing scheduling state");
            flushSchedulingState();
            return true;
        default:
            SPDLOG_ERROR("Unrecognised flush type");
            return false;
    }
}

void Planner::flushHosts()
{
    faabric::util::FullLock lock(plannerMx);

    state.hostMap.clear();
    state.activeHosts.clear();
}

void Planner::flushExecutors()
{
    faabric::util::FullLock lock(plannerMx);
    faabric::util::FullLock rflock(reconfigMx);

    if (stateAwareScheduler) {
        stateAwareScheduler->resetScheduler();
        // resetScheduler keeps the cluster view (the other modes also run it
        // on every migration). A flush starts over, so drop it too: it holds
        // the old run's loads and state moves.
        stateAwareScheduler->setClusterWorkerStats({});
    }
    flushGeneration++;

    migrationVersion = 0;
    migrationDurations.clear();
    rescheduleRecords.clear();
    unchangedReschedules = 0;
    lastSyncCost = {};
    lastRescheduleEndMs = 0;

    auto availableHosts = getAvailableHosts(true);
    for (const auto& host : availableHosts) {
        SPDLOG_INFO("Planner sending EXECUTOR flush to {}", host->ip());
        faabric::scheduler::getFunctionCallClient(host->ip())->sendFlush();
    }
}

void Planner::flushSchedulingState()
{
    faabric::util::FullLock lock(plannerMx);
    faabric::util::FullLock rflock(reconfigMx);

    state.inFlightReqs.clear();
    state.appResults.clear();
    state.appResultWaiters.clear();
    state.numMigrations = 0;
    state.inFlightApps.clear();
    state.appStartTimes.clear();
    state.applicationMetrics =
      std::make_unique<ApplicationMetrics>("defaultApp", 1);
    state.applicationMetrics->setCoeffEstimatorEnabled(
      coeffEstimatorUsedBy(scheduleMode));

    state.activeHosts = convertToHostMap(state.hostMap);
    schedHostNum = 0;

    // Requests of the old run still waiting to be scheduled or dispatched
    // must not leak into the next one.
    std::shared_ptr<faabric::Message> dropped;
    while (waitingMessageQueue.try_dequeue(dropped)) {
    }
    state.scheduledMsgsMap.clear();
    runtimeStats.reset();
    nextInputSeq = 1;
    droppedMismatchedMsgs = 0;
    flushGeneration++;
}

std::vector<std::shared_ptr<Host>> Planner::getAvailableHosts(bool locked)
{
    // SPDLOG_DEBUG("Planner received request to get available hosts");

    // Acquire a full lock because we will also remove the hosts that have
    // timed out
    std::unique_ptr<faabric::util::FullLock> lock;
    if (!locked) {
        lock = std::make_unique<faabric::util::FullLock>(plannerMx);
    }

    std::vector<std::string> hostsToRemove;
    std::vector<std::shared_ptr<Host>> availableHosts;
    auto timeNowMs = faabric::util::getGlobalClock().epochMillis();
    for (const auto& [ip, host] : state.hostMap) {
        if (isHostExpired(host, timeNowMs)) {
            hostsToRemove.push_back(ip);
        } else {
            availableHosts.push_back(host);
        }
    }

    for (const auto& host : hostsToRemove) {
        state.hostMap.erase(host);
    }

    return availableHosts;
}

// Deliberately take a const reference as an argument to force a copy and take
// ownership of the host
bool Planner::registerHost(const Host& hostIn, bool overwrite)
{
    SPDLOG_TRACE("Planner received request to register host {}", hostIn.ip());

    // Sanity check the input argument
    if (hostIn.slots() < 0) {
        SPDLOG_ERROR(
          "Received erroneous request to register host {} with {} slots",
          hostIn.ip(),
          hostIn.slots());
        return false;
    }

    bool requireHostSync = false;
    faabric::util::FullLock lock(plannerMx);
    faabric::util::FullLock rflock(reconfigMx);
    auto it = state.hostMap.find(hostIn.ip());
    if (it == state.hostMap.end() || isHostExpired(it->second)) {
        // If the host entry has expired, we remove it and treat the host
        // as a new one
        if (it != state.hostMap.end()) {
            state.hostMap.erase(it);
        }

        // If its the first time we see this IP, give it a UID and add it to
        // the map
        SPDLOG_INFO(
          "Registering host {} with {} slots", hostIn.ip(), hostIn.slots());
        auto regHost = std::make_shared<Host>(hostIn);
        state.hostMap.emplace(
          std::make_pair<std::string, std::shared_ptr<Host>>(
            (std::string)hostIn.ip(), std::move(regHost)));
        requireHostSync = true;
    } else if (it != state.hostMap.end() && overwrite) {
        // We allow overwritting the host state by sending another register
        // request with same IP but different host resources. This is useful
        // for testing and resetting purposes
        SPDLOG_INFO("Overwritting host {} with {} slots (used {})",
                    hostIn.ip(),
                    hostIn.slots(),
                    hostIn.usedslots());
        it->second->set_slots(hostIn.slots());
        it->second->set_usedslots(hostIn.usedslots());
        requireHostSync = true;
    } else if (it != state.hostMap.end()) {
        SPDLOG_TRACE("NOT overwritting host {} with {} slots (used {})",
                     hostIn.ip(),
                     hostIn.slots(),
                     hostIn.usedslots());
    }

    if (requireHostSync) {
        // Update the host map to decentralized schedulers.
        for (const auto& [ip, host] : state.hostMap) {
            host->set_hostsync(true);
        }
        state.activeHosts = convertToHostMap(state.hostMap);
    }

    // Irrespective, set the timestamp
    SPDLOG_TRACE("Setting timestamp for host {}", hostIn.ip());
    state.hostMap.at(hostIn.ip())
      ->mutable_registerts()
      ->set_epochms(faabric::util::getGlobalClock().epochMillis());

    return true;
}

const std::pair<bool, HostPtrMap&> Planner::getRegisteredHost(
  std::string hostIp)
{
    // FullLock: hostsync is a write, SharedLock would be a data race.
    faabric::util::FullLock lock(plannerMx);

    auto it = state.hostMap.find(hostIp);
    if (it == state.hostMap.end()) {
        SPDLOG_ERROR("Host {} not found in planner", hostIp);
        throw std::runtime_error("Host not found in planner");
    }
    if (it->second->hostsync()) {
        it->second->set_hostsync(false);
        return { true, state.hostMap };
    }

    return { false, state.hostMap };
}

void Planner::removeHost(const Host& hostIn)
{
    SPDLOG_INFO("Planner received request to remove host {}", hostIn.ip());

    // We could acquire first a read lock to see if the host is in the host
    // map, and then acquire a write lock to remove it, but we don't do it
    // as we don't expect that much throughput in the planner
    faabric::util::FullLock lock(plannerMx);

    auto it = state.hostMap.find(hostIn.ip());
    if (it != state.hostMap.end()) {
        SPDLOG_DEBUG("Planner removing host {}", hostIn.ip());
        state.hostMap.erase(it);
    }
    state.activeHosts = convertToHostMap(state.hostMap);
}

bool Planner::isHostExpired(std::shared_ptr<Host> host, long epochTimeMs)
{
    // Allow calling the method without a timestamp, and we calculate it now
    if (epochTimeMs == 0) {
        epochTimeMs = faabric::util::getGlobalClock().epochMillis();
    }

    long hostTimeoutMs = getConfig().hosttimeout() * 1000;
    return (epochTimeMs - host->registerts().epochms()) > hostTimeoutMs;
}

// IMPORTANT : A -> B. But the message result of B can be set before A.
void Planner::setMessageResultBatch(
  std::shared_ptr<faabric::BatchExecuteRequest> batchMsg,
  int64_t wireBytes)
{
    SPDLOG_DEBUG("Planner received message result batch with {} messages",
                 batchMsg->messages_size());

    RETURN_IF_OUTPUTTING
    resultBytesPending.fetch_add(wireBytes, std::memory_order_relaxed);
    resultBatchQueue.enqueue(std::move(batchMsg));
    while (true) {
        // Someone is taking results in: ours goes with theirs.
        {
            std::unique_lock<std::mutex> drain(resultDrainMx,
                                               std::try_to_lock);
            if (!drain.owns_lock()) {
                return;
            }
            drainMessageResults();
        }
        // A batch left between the last look and the unlock found the drain
        // taken and nobody to hand it to.
        if (resultBatchQueue.size() == 0) {
            return;
        }
    }
}

void Planner::drainMessageResults()
{
    std::vector<std::shared_ptr<faabric::BatchExecuteRequest>> batches;
    std::shared_ptr<faabric::BatchExecuteRequest> next;
    while (resultBatchQueue.try_dequeue(next)) {
        batches.push_back(std::move(next));
    }
    if (batches.empty()) {
        return;
    }

    int64_t cpuStartNs = faabric::util::getCpuTimeNano();
    int64_t waitStartUs = faabric::util::getGlobalClock().epochMicros();
    faabric::util::FullLock reqStatusLock(state.reqStatusMx);
    int64_t heldStartUs = faabric::util::getGlobalClock().epochMicros();
    RETURN_IF_OUTPUTTING

    SPDLOG_DEBUG("InFlightApps size before set: {}", state.inFlightApps.size());
    int results = 0;
    bool anyFinished = false;
    for (auto& batchMsg : batches) {
        results += batchMsg->messages_size();
        for (int msgIdx = 0; msgIdx < batchMsg->messages_size(); msgIdx++) {
            // Every result of every worker comes through here under one
            // lock: take the message over rather than copy it. Nothing reads
            // the batch afterwards.
            auto msgPtr = std::make_shared<faabric::Message>();
            msgPtr->Swap(batchMsg->mutable_messages(msgIdx));
            const faabric::Message& msg = *msgPtr;
            int appId = msg.appid();
            int msgId = msg.id();

            // This check ensures we don't process results for an app that
            // should have already been cleaned up.
            if (!state.inFlightApps.contains(appId)) {
                SPDLOG_WARN(
                  "App {} is not in flight but received result for msg {}",
                  appId,
                  msgId);
                continue;
            }

            // Store the result for the current message
            auto& resultRecord = state.appResults[appId];
            resultRecord[msgId] = msgPtr;

            // For each message this one chained to, add it to the in-flight
            // set ONLY if we haven't already seen its result.
            auto& inFlightMsgs = state.inFlightApps[appId];
            for (int32_t chainedMsgId : msg.chainedmsgids()) {
                if (!resultRecord.contains(chainedMsgId)) {
                    inFlightMsgs.insert(chainedMsgId);
                }
            }

            // Remove the current message from the in-flight set
            inFlightMsgs.erase(msgId);

            // If this was the last in-flight message for the app, clean up.
            if (inFlightMsgs.empty()) {
                int inFlightCount = state.inFlightApps.size() - 1;
                // Record metrics before erasing the results
                int64_t recordStartTime = state.appStartTimes[appId];
                state.applicationMetrics->record(
                  state.appResults.at(appId), inFlightCount, recordStartTime);
                // Erase the app from tracking
                state.appResults.erase(appId);
                state.inFlightApps.erase(appId);
                state.appStartTimes.erase(appId);
                anyFinished = true;
            }
        }
    }
    SPDLOG_DEBUG("InFlightApps size after set: {}", state.inFlightApps.size());
    if (state.applicationMetrics) {
        int64_t cpuEndNs = faabric::util::getCpuTimeNano();
        state.applicationMetrics->recordPlannerResults(
          static_cast<int64_t>(batches.size()),
          results,
          cpuStartNs >= 0 && cpuEndNs >= cpuStartNs ? cpuEndNs - cpuStartNs : 0,
          heldStartUs - waitStartUs,
          faabric::util::getGlobalClock().epochMicros() - heldStartUs,
          resultBytesPending.exchange(0, std::memory_order_relaxed));
    }
    reqStatusLock.unlock();
    // In-flight slots are free: inputs held back may go now.
    if (anyFinished) {
        inputWake.notify();
    }
}

std::shared_ptr<faabric::BatchExecuteRequestStatus> Planner::getBatchResults(
  int32_t appId)
{
    auto berStatus = faabric::util::batchExecStatusFactory(appId);

    // Acquire a read lock to copy all the results we have for this batch
    {
        faabric::util::SharedLock lock(plannerMx);

        if (!state.appResults.contains(appId)) {
            return nullptr;
        }

        // If it's not finish, we just return the empty result
        if (state.inFlightApps.contains(appId)) {
            berStatus->set_finished(false);
            return berStatus;
        }

        for (auto msgResultPair : state.appResults.at(appId)) {
            *berStatus->add_messageresults() = *(msgResultPair.second);
        }

        // Set the finished condition
        berStatus->set_finished(!state.inFlightApps.contains(appId));

        // WARNING: It might affect the get message result function and the
        // ExecGraph function. But in stream processing, it is not a problem.
        // Clean the queried results.
        if (berStatus->finished()) {
            state.appResults.erase(appId);
        }
    }

    return berStatus;
}

std::shared_ptr<faabric::batch_scheduler::SchedulingDecision>
Planner::getSchedulingDecision(std::shared_ptr<BatchExecuteRequest> req)
{
    int appId = req->appid();

    // Acquire a read lock to get the scheduling decision for the requested app
    faabric::util::SharedLock lock(plannerMx);

    if (state.inFlightReqs.find(appId) == state.inFlightReqs.end()) {
        return nullptr;
    }

    return state.inFlightReqs.at(appId).second;
}

int Planner::getNumMigrations()
{
    return state.numMigrations.load(std::memory_order_acquire);
}

bool Planner::enqueueBatchRequest(
  std::shared_ptr<faabric::BatchExecuteRequest> req)
{
    int msgCount = req->messages_size();
    state.applicationMetrics->recordInputRate(msgCount);
    if (waitingMessageQueue.size() + msgCount > maxWaitingQueueSize) {
        SPDLOG_DEBUG("Waiting message queue is full (Current: {}, Incoming: "
                     "{}). Rejecting request.",
                     waitingMessageQueue.size(),
                     msgCount);
        return false;
    }

    int64_t enqueueTimeMicros = faabric::util::getGlobalClock().epochMicros();
    int64_t firstSeq = nextInputSeq.fetch_add(msgCount);
    // scheduleMessages drops an input whose appId and chainedId differ. Said
    // here too, as it arrives, so the two logs tell whether it came in like
    // that or was changed while it waited. Logged only: it is dropped there.
    int mismatched = 0;
    for (int i = 0; i < msgCount; i++) {
        const auto& m = req->messages(i);
        if (m.appid() != m.chainedid()) {
            if (mismatched == 0) {
                SPDLOG_ERROR("Planner input arrived with appId {} ({:#x}) != "
                             "chainedId {} ({:#x}): message {} of {} in batch "
                             "appId {}, id {}, {}/{}",
                             m.appid(),
                             static_cast<uint32_t>(m.appid()),
                             m.chainedid(),
                             static_cast<uint32_t>(m.chainedid()),
                             i,
                             msgCount,
                             req->appid(),
                             m.id(),
                             m.user(),
                             m.function());
            }
            mismatched++;
        }
    }
    if (mismatched > 1) {
        SPDLOG_ERROR("Planner input batch appId {} had {} of {} messages with "
                     "appId != chainedId",
                     req->appid(),
                     mismatched,
                     msgCount);
    }
    // Moved out, not copied: the caller only reads the app id back.
    for (int i = 0; i < msgCount; i++) {
        auto msgPtr = std::make_shared<faabric::Message>();
        msgPtr->Swap(req->mutable_messages(i));
        (*msgPtr->mutable_metricrecorder())[PLANNER_ENQUEUE_TIME_KEY] =
          enqueueTimeMicros;
        // Everything descending from this input carries these, and is ranked
        // by them wherever it waits.
        msgPtr->set_inputarrivaltime(enqueueTimeMicros);
        msgPtr->set_inputseq(firstSeq + i);
        waitingMessageQueue.enqueue(msgPtr);
    }
    inputWake.notify();

    SPDLOG_DEBUG("Enqueued {} messages. Current waiting queue size: {}",
                 msgCount,
                 waitingMessageQueue.size());
    return true;
}

void Planner::processWaitingQueueLoop()
{
    while (!stopThreadTimer) {
        // Schedule inputs as soon as there are some; whatever arrives while a
        // round is scheduled goes with the next one.
        inputWake.wait(SAFETY_WAKE);
        if (stopThreadTimer) {
            break;
        }

        CONTINUE_IF_OUTPUTTING

        // Checking in-flight apps and schedule if with available slots.
        int currentInflight = getInFlightAppsSize();
        int availableSlots = maxInflightApps.load() - currentInflight;

        if (availableSlots > 0 && waitingMessageQueue.size() > 0) {

            int msgsToSchedule = std::min(
              availableSlots, static_cast<int>(waitingMessageQueue.size()));
            auto tempBatchReq =
              std::make_shared<faabric::BatchExecuteRequest>();

            for (int i = 0; i < msgsToSchedule; ++i) {
                std::shared_ptr<faabric::Message> msg;
                if (waitingMessageQueue.try_dequeue(msg)) {
                    // The queue held the only reference.
                    tempBatchReq->add_messages()->Swap(msg.get());
                } else {
                    break;
                }
            }
            if (tempBatchReq->messages_size() > 0) {
                SPDLOG_DEBUG("Dequeued {} messages. Sending to schedule...",
                             tempBatchReq->messages_size());
                scheduleMessages(tempBatchReq, false);
            }
            // Any the in-flight limit held back go when the next app finishes,
            // which wakes us.
        }
    }
}

// Schedule Messages should not called when reschedule state, outputting the
// result.
void Planner::scheduleMessages(std::shared_ptr<BatchExecuteRequest> req,
                               bool isChained)
{
    SPDLOG_DEBUG("Planner is Scheduling {} messages", req->messages_size());
    auto currentTime = faabric::util::getGlobalClock().epochMicros();

    // When outputing result, we doesn't allow any schedule message operation.
    RETURN_IF_OUTPUTTING
    // First loop: handle state without creating a shared_ptr
    faabric::util::FullLock lock(plannerMx);
    // check again
    RETURN_IF_OUTPUTTING
    int i = 0;
    while (i < req->messages_size()) {
        auto* message = req->mutable_messages(i); // Use a pointer directly

        // Record the chained call count
        int appid = message->appid();
        int chainedid = message->chainedid();
        // Now we asssume AppId is equal to ChainedId. One that breaks it is
        // dropped -- before it is counted in flight, so nothing waits for it
        // -- rather than taking the planner and the whole run down with it.
        if (chainedid != appid) {
            int64_t dropped =
              droppedMismatchedMsgs.fetch_add(1, std::memory_order_relaxed) + 1;
            SPDLOG_ERROR(
              "Dropping {} message with appId {} ({:#x}) != chainedId {} "
              "({:#x}): id {}, inputSeq {}, inputArrivalTime {}, {}/{}, "
              "message {} of {}, waiting queue {}, {} dropped so far",
              isChained ? "chained" : "input",
              appid,
              static_cast<uint32_t>(appid),
              chainedid,
              static_cast<uint32_t>(chainedid),
              message->id(),
              message->inputseq(),
              message->inputarrivaltime(),
              message->user(),
              message->function(),
              i,
              req->messages_size(),
              waitingMessageQueue.size(),
              dropped);
            req->mutable_messages()->DeleteSubrange(i, 1);
            continue;
        }
        {
            faabric::util::FullLock reqStatusLock(state.reqStatusMx);
            if (!isChained) {
                // Flush the old chainedId
                // SPDLOG_DEBUG("Scheduling message with appId {} and msgId {}",
                //              appid,
                //              message->id());
                state.inFlightApps[appid].clear();
                state.inFlightApps[appid].insert(message->id());
                state.appStartTimes[appid] =
                  faabric::util::getGlobalClock().epochMicros();
                message->set_plannerqueuetime(currentTime);
            }
            // state.inFlightApps[appid]++;
        }

        i++; // Only increment i if a message was not removed
    }
    if (req->messages_size() == 0) {
        return;
    }

    // Second loop: move the messages out of the request, which nothing reads
    // after this
    std::vector<std::unique_ptr<faabric::Message>> messages;
    messages.reserve(req->messages_size());
    for (int i = 0; i < req->messages_size(); i++) {
        auto message = std::make_unique<faabric::Message>();
        message->Swap(req->mutable_messages(i));
        messages.push_back(std::move(message));
    }
    // Routing only, in CPU and in wall time: what the scheduling decisions
    // cost.
    int64_t routingStartNs = faabric::util::getCpuTimeNano();
    auto routingWallStart = faabric::util::startTimer();
    auto hosts =
      stateAwareScheduler->scheduleMessagesBatch(state.activeHosts, messages);
    int64_t routingWallNs = faabric::util::getTimeDiffNanos(routingWallStart);
    int64_t routingEndNs = faabric::util::getCpuTimeNano();
    if (scheduleMode == batch_scheduler::ModeFlux && state.applicationMetrics &&
        routingStartNs >= 0 && routingEndNs >= routingStartNs) {
        state.applicationMetrics->recordPlannerRouting(
          routingEndNs - routingStartNs,
          routingWallNs,
          static_cast<int64_t>(messages.size()));
    }

    doEnqueueSchedMessages(hosts, std::move(messages)); // Move ownership
}

void Planner::doEnqueueSchedMessages(
  std::vector<std::string> hosts,
  std::vector<std::unique_ptr<faabric::Message>> msgs)
{
    std::map<std::string, std::map<std::string, int>> msgCallsCounter;

    auto currentTime = faabric::util::getGlobalClock().epochMicros();
    bool starts = state.scheduledMsgsMap.empty();
    if (starts && !msgs.empty()) {
        state.scheduledFirstAtUs = currentTime;
    }
    size_t fullest = 0;
    for (int i = 0; i < msgs.size(); i++) {
        auto msg = std::move(msgs[i]);
        auto host = hosts[i];
        msg->set_plannerpoptime(currentTime);

        std::string userFuncPar = faabric::util::getUserFuncPar(*msg);
        msgCallsCounter[userFuncPar][host]++;

        auto& waiting = state.scheduledMsgsMap[host];
        waiting.push_back(std::move(msg));
        fullest = std::max(fullest, waiting.size());
    }
    // With a linger the dispatcher sleeps through it: it needs waking only
    // to start a round, or to send one a worker's share has filled.
    if (inputBatchLingerUs.load(std::memory_order_relaxed) <= 0 || starts ||
        fullest >= static_cast<size_t>(std::max(
                     1, inputBatchMax.load(std::memory_order_relaxed)))) {
        scheduledWake.notify();
    }

    for (auto& [instancesName, hostCounter] : msgCallsCounter) {
        for (auto& [host, count] : hostCounter) {
            runtimeStats.instanceGenerate(instancesName, host, count);
        }
    }
}

void Planner::dequeueScheduledMsgs()
{
    // The sends to the hosts, side by side, on threads kept for it.
    faabric::util::ParallelRunner senders;
    while (!stopThreadTimer) {
        // Send scheduled requests as soon as there are some -- or, with a
        // linger, once the oldest has waited it out or one worker's share is
        // full; whatever is scheduled while a round is being sent goes with
        // the next one.
        scheduledWake.wait(SAFETY_WAKE);
        if (stopThreadTimer) {
            break;
        }
        int lingerUs = inputBatchLingerUs.load(std::memory_order_relaxed);
        if (lingerUs > 0) {
            size_t maxRequests = static_cast<size_t>(
              std::max(1, inputBatchMax.load(std::memory_order_relaxed)));
            while (!stopThreadTimer) {
                int64_t waitUs = 0;
                {
                    faabric::util::SharedLock lock(plannerMx);
                    if (state.scheduledMsgsMap.empty()) {
                        break;
                    }
                    bool full = false;
                    for (const auto& [hostIp, msgsList] :
                         state.scheduledMsgsMap) {
                        full = full || msgsList.size() >= maxRequests;
                    }
                    if (full) {
                        break;
                    }
                    waitUs = state.scheduledFirstAtUs + lingerUs -
                             faabric::util::getGlobalClock().epochMicros();
                }
                if (waitUs <= 0) {
                    break;
                }
                scheduledWake.wait(std::chrono::microseconds(waitUs));
            }
            if (stopThreadTimer) {
                break;
            }
        }
        // Lock only for copying and clearing `scheduledMsgsMap`
        CONTINUE_IF_OUTPUTTING
        faabric::util::FullLock lock(plannerMx);
        CONTINUE_IF_OUTPUTTING
        if (state.scheduledMsgsMap.empty()) {
            lock.unlock();
            continue;
        }
        auto currentTime = faabric::util::getGlobalClock().epochMicros();

        // Create a local filtered copy of scheduledRequestsMap
        std::map<std::string, std::list<std::unique_ptr<faabric::Message>>>
          msgsCallMap;
        for (auto& [hostIp, msgsList] : state.scheduledMsgsMap) {
            if (msgsList.empty()) {
                continue;
            }
            for (auto& msg : msgsList) {
                // We only set the dispatch time for input.
                // For chained message, dispatch time is set from worker (it is
                // not zero).
                if (msg->plannerdispatchtime() == 0) {
                    msg->set_plannerdispatchtime(currentTime);
                }
            }
            msgsCallMap[hostIp] = std::move(msgsList); // Move ownership
        }
        state.scheduledMsgsMap.clear();
        if (state.applicationMetrics && !msgsCallMap.empty()) {
            int64_t requests = 0;
            for (const auto& [hostIp, msgs] : msgsCallMap) {
                requests += static_cast<int64_t>(msgs.size());
            }
            state.applicationMetrics->recordPlannerDispatch(
              static_cast<int64_t>(msgsCallMap.size()), requests);
        }
        // Sending takes a while; scheduling must not wait on it.
        lock.unlock();
        if (msgsCallMap.empty()) {
            continue;
        }

        // Parallel execution of function calls for each host, every mode
        // alike: synchronously, each reply carrying the worker's room, which
        // ModeFlux routes the next inputs by. The hosts side by side -- the
        // last one on this thread, which would only be waiting otherwise.
        bool keepRoom = scheduleMode == batch_scheduler::ModeFlux &&
                        stateAwareScheduler->fluxOwnsUnits();
        auto sendTo = [this, keepRoom](
                        const std::string& hostIp,
                        std::list<std::unique_ptr<faabric::Message>> msgsIn) {
            try {
                auto room = faabric::scheduler::getFunctionCallClient(hostIp)
                              ->executeFunctionsBatchSync(std::move(msgsIn));
                if (keepRoom) {
                    stateAwareScheduler->noteFluxRoom(hostIp, room);
                }
            } catch (const std::exception& e) {
                SPDLOG_ERROR(
                  "Could not send inputs to {}: {}", hostIp, e.what());
            }
        };
        // All of them done before the next round.
        std::vector<std::function<void()>> sends;
        sends.reserve(msgsCallMap.size());
        for (auto it = msgsCallMap.begin(); it != msgsCallMap.end(); ++it) {
            sends.emplace_back(
              [&sendTo, it]() { sendTo(it->first, std::move(it->second)); });
        }
        senders.run(sends);
    }
}

int Planner::getInFlightAppsSize()
{
    faabric::util::SharedLock reqStatusLock(state.reqStatusMx);
    // SPDLOG_DEBUG("Getting in-flight apps size: {}",
    // state.inFlightApps.size());
    return state.inFlightApps.size();
}

std::map<std::string, FunctionMetrics> Planner::collectMetrics()
{
    // metrics states contains two types information: topology and function
    // Topology info is stored with source function name: UserFunction
    // Function info is stored with function name with parallelism:
    // UserFuncPar
    std::map<std::string, FunctionMetrics> metricsStats;
    SPDLOG_ERROR("Collecting metrics is not implemented yet");
    throw std::runtime_error("Collecting metrics is not implemented yet");
    return metricsStats;
}

/***
 * The logic of registerApp is save the application workflow in the scheduler
 ***/

bool Planner::registerApp(faabric::planner::RegisterApplicationRequest& rawReq,
                          std::unique_ptr<batch_scheduler::Application> app)
{
    SPDLOG_INFO("Planner registers application {}", app->getName());
    faabric::util::FullLock lock(plannerMx);
    stateAwareScheduler->registerApp(std::move(app));
    distributeApp(rawReq);

    // ModeFlux places nothing here: operators are not pinned and a shard's
    // owner is claimed in Redis the first time a request is routed to it, so
    // distributing the DAG is the whole of registration. It also runs on the
    // full cluster rather than a `schedHostNum` prefix -- workers route over
    // every registered host (Scheduler::routableHosts), and narrowing the
    // planner's view would only make the two disagree on which host to
    // propose as a shard's owner.
    if (scheduleMode == batch_scheduler::ModeFlux) {
        SPDLOG_INFO("Planner is in ModeFlux, skipping scheduling");
        state.activeHosts = convertToHostMap(state.hostMap);
        return true;
    }

    if (schedHostNum != 0 && schedHostNum < state.hostMap.size()) {
        auto tempHostMap = convertToHostMap(state.hostMap);
        state.activeHosts =
          faabric::util::getFirstNElements(tempHostMap, schedHostNum);
    }

    stateAwareScheduler->initApp(state.activeHosts);
    stateAwareScheduler->scheduleApp(state.activeHosts);
    int curVersion = migrationVersion++;
    doDistributeStatesInfo(curVersion, {}, true);
    // The first partition counts as an iteration: the next one waits out its
    // cooldown and is judged against what this one delivers.
    lastRescheduleEndMs = faabric::util::getGlobalClock().epochMillis();
    faasFlowReferenceLatencyUs = 0;

    return true;
}

void Planner::distributeApp(
  faabric::planner::RegisterApplicationRequest& rawReq)
{
    SPDLOG_INFO("Planner distributes application {} to workers",
                rawReq.appname());
    auto req =
      std::make_shared<faabric::planner::RegisterApplicationRequest>(rawReq);
    std::vector<std::thread> threads;
    for (const auto& [ip, host] : state.hostMap) {
        threads.emplace_back([&, ip]() {
            try {
                SPDLOG_DEBUG("Planner distributes application to host {}", ip);
                faabric::scheduler::getFunctionCallClient(ip)
                  ->registerApplication(req);
            } catch (const std::exception& e) {
                SPDLOG_ERROR("Failed to distributes application to host {}: {}",
                             ip,
                             e.what());
                throw e;
            }
        });
    }
    for (auto& t : threads) {
        if (t.joinable()) {
            t.join();
        }
    }
}

void Planner::doDistributeCustomInfo(
  std::shared_ptr<faabric::CustomRequest> msg)
{
    int hostSize = state.hostMap.size();
    SPDLOG_INFO("Planner distribute custom info to {} hosts", hostSize);
    std::vector<std::thread> threads;
    for (const auto& [ip, host] : state.hostMap) {
        threads.emplace_back([&, ip]() {
            try {
                SPDLOG_DEBUG("Planner distributes custom to host {}", ip);
                faabric::scheduler::getFunctionCallClient(ip)->custom(msg);
            } catch (const std::exception& e) {
                SPDLOG_ERROR("Failed to distributes application to host {}: {}",
                             ip,
                             e.what());
                throw e;
            }
        });
    }
    for (auto& t : threads) {
        if (t.joinable()) {
            t.join();
        }
    }
}

void logMigrationMap(std::string_view title,
                     const std::map<std::string, std::set<std::string>>& map,
                     const char* arrow)
{
    std::stringstream ss;
    ss << title << ": ";
    for (const auto& [key, valSet] : map) {
        ss << "[" << key << " " << arrow << " { ";
        for (const auto& item : valSet) {
            ss << item << " ";
        }
        ss << "}] ";
    }
    SPDLOG_INFO("{}", ss.str());
}

template<typename ProtoMapType>
void fillProtoMap(ProtoMapType* protoMap,
                  const std::map<std::string, std::set<std::string>>& srcMap)
{
    if (!protoMap)
        return;

    for (const auto& [ip, hosts] : srcMap) {
        auto& hostList = (*protoMap)[ip];
        for (const auto& host : hosts) {
            hostList.add_hosts(host);
        }
    }
}

void Planner::doDistributeStatesInfo(
  int curVersion,
  const std::map<std::string, faabric::batch_scheduler::ScheduledOperator>
    preOperatorsMap,
  bool initialize)
{
    int hostSize = state.hostMap.size();
    SPDLOG_INFO("Planner distribute state info to {} hosts", hostSize);

    // Prepare state info sync request
    auto registStatesInfo = stateAwareScheduler->getStateInfo();
    auto req = std::make_shared<faabric::planner::SyncStatesInfoRequest>();
    for (const auto& [func, info] : registStatesInfo) {
        auto stateInfo = req->add_statesinfo();
        stateInfo->set_functionname(info.functionName);
        stateInfo->set_partitionby(info.partitionBy);
        stateInfo->set_statekey(info.stateKey);
        stateInfo->set_parallelism(info.parallelism);
        for (const auto& [idx, host] : info.stateHost) {
            stateInfo->mutable_statehost()->insert({ idx, host });
        }
    }

    auto scheduledOperatorsMap =
      stateAwareScheduler->getScheduledOperatorsMap();

    faabric::util::serializeScheduledOperatorMap(req, scheduledOperatorsMap);

    long startTime = faabric::util::getGlobalClock().epochMillis();

    // If not initialize, workers has to migration state and messages.
    if (!initialize) {
        std::map<std::string, std::set<std::string>> transDestinationMap;
        std::map<std::string, std::set<std::string>> transSourceMap;

        for (const auto& [userFunc, preState] : preOperatorsMap) {
            auto it = scheduledOperatorsMap.find(userFunc);
            if (it == scheduledOperatorsMap.end()) {
                SPDLOG_ERROR(
                  "Scheduled operator map does not contain user function {}",
                  userFunc);
                throw std::runtime_error(
                  "Scheduled operator map does not contain user function");
            }

            const auto& currentHosts = it->second.weightDist;
            for (const auto& [oldHost, _] : preState.weightDist) {
                for (const auto& [curHost, _] : currentHosts) {
                    transDestinationMap[oldHost].insert(curHost);
                    transSourceMap[curHost].insert(oldHost);
                }
            }
        }

        logMigrationMap("Migration Destination Map", transDestinationMap, "->");
        logMigrationMap("Migration Source Map", transSourceMap, "<-");

        fillProtoMap(req->mutable_transdestinationmap(), transDestinationMap);
        fillProtoMap(req->mutable_transsourcemap(), transSourceMap);
    }

    state.applicationMetrics->setVersion(curVersion);

    req->set_migrationversion(curVersion);
    req->set_is_initialize(initialize);

    SPDLOG_INFO("Planner begin sending states");
    SyncCost syncCost;
    std::mutex syncCostMx;
    auto& clock = faabric::util::getGlobalClock();
    // One round: the request to every worker at once, back when all have
    // answered. Returns how many did not.
    auto broadcast =
      [&](const std::shared_ptr<faabric::planner::SyncStatesInfoRequest>&
            roundReq,
          const std::function<void(
            const faabric::planner::SyncStatesInfoResponse&)>& onReply) {
          int failed = 0;
          std::vector<std::thread> threads;
          for (const auto& [ip, host] : state.hostMap) {
              threads.emplace_back([&, ip]() {
                  try {
                      SPDLOG_DEBUG("Planner sync state info to host {}", ip);
                      auto resp = faabric::scheduler::getFunctionCallClient(ip)
                                    ->syncStateInfo(roundReq);
                      int64_t ackUs = clock.epochMicros();
                      std::lock_guard<std::mutex> costLock(syncCostMx);
                      syncCost.lastAckUs = std::max(syncCost.lastAckUs, ackUs);
                      onReply(resp);
                  } catch (const std::exception& e) {
                      // An exception leaving this thread would terminate the
                      // planner: skip the worker and say so instead.
                      SPDLOG_ERROR("Failed to sync state info (phase {}) to "
                                   "host {}: {}",
                                   roundReq->phase(),
                                   ip,
                                   e.what());
                      std::lock_guard<std::mutex> costLock(syncCostMx);
                      failed++;
                  } catch (...) {
                      SPDLOG_ERROR("Failed to sync state info (phase {}) to "
                                   "host {}",
                                   roundReq->phase(),
                                   ip);
                      std::lock_guard<std::mutex> costLock(syncCostMx);
                      failed++;
                  }
              });
          }
          for (auto& t : threads) {
              if (t.joinable()) {
                  t.join();
              }
          }
          return failed;
      };
    // What a worker says once it has its tables, state and requests.
    auto takeMigrated = [&](const faabric::planner::SyncStatesInfoResponse&
                              resp) {
        syncCost.workers++;
        syncCost.packUsMax =
          std::max<int64_t>(syncCost.packUsMax, resp.packus());
        syncCost.sendUsMax =
          std::max<int64_t>(syncCost.sendUsMax, resp.sendus());
        syncCost.waitUsMax =
          std::max<int64_t>(syncCost.waitUsMax, resp.waitus());
        syncCost.stateBytes += resp.statebytes();
        syncCost.sentStateBytes += resp.sentstatebytes();
        syncCost.queuedMessages += resp.queuedmessages();
        syncCost.sentMessages += resp.sentmessages();
    };
    auto takePause = [&](const faabric::planner::SyncStatesInfoResponse& resp) {
        syncCost.workerPauseUsSum += resp.pauseus();
        syncCost.workerPauseUsMax =
          std::max<int64_t>(syncCost.workerPauseUsMax, resp.pauseus());
    };

    if (initialize) {
        // Nothing runs yet: one call does it.
        req->set_phase(0);
        syncCost.failedWorkers =
          broadcast(req, [&](const auto& resp) {
              takeMigrated(resp);
              takePause(resp);
          });
    } else {
        // Three rounds with a barrier between them (see the request): every
        // worker stops, then every worker migrates, then every worker
        // resumes. A worker that failed a round is still asked to resume,
        // so none is left paused.
        auto controlReq =
          std::make_shared<faabric::planner::SyncStatesInfoRequest>();
        controlReq->set_migrationversion(curVersion);

        int64_t pauseAtUs = clock.epochMicros();
        controlReq->set_phase(1);
        int pauseFailed = broadcast(controlReq, [&](const auto& resp) {
            syncCost.drainUsMax =
              std::max<int64_t>(syncCost.drainUsMax, resp.drainus());
        });
        if (pauseFailed > 0) {
            SPDLOG_ERROR("Planner state info version {}: {} of {} workers did "
                         "not pause; they may still route by the old tables",
                         curVersion,
                         pauseFailed,
                         hostSize);
        }

        int64_t migrateAtUs = clock.epochMicros();
        req->set_phase(2);
        syncCost.failedWorkers = broadcast(req, takeMigrated);

        int64_t resumeAtUs = clock.epochMicros();
        auto resumeReq =
          std::make_shared<faabric::planner::SyncStatesInfoRequest>();
        resumeReq->set_migrationversion(curVersion);
        resumeReq->set_phase(3);
        int resumeFailed = broadcast(resumeReq, takePause);
        int64_t resumedAtUs = clock.epochMicros();
        if (resumeFailed > 0) {
            SPDLOG_ERROR("Planner state info version {}: {} of {} workers did "
                         "not confirm they resumed",
                         curVersion,
                         resumeFailed,
                         hostSize);
        }
        syncCost.pausePhaseUs = migrateAtUs - pauseAtUs;
        syncCost.migratePhaseUs = resumeAtUs - migrateAtUs;
        syncCost.resumePhaseUs = resumedAtUs - resumeAtUs;
        SPDLOG_INFO("Planner state info version {}: pause {} / migrate {} / "
                    "resume {} us",
                    curVersion,
                    syncCost.pausePhaseUs,
                    syncCost.migratePhaseUs,
                    syncCost.resumePhaseUs);
    }
    if (syncCost.failedWorkers > 0) {
        SPDLOG_ERROR("Planner state info version {}: {} of {} workers did not "
                     "take it and keep the previous tables",
                     curVersion,
                     syncCost.failedWorkers,
                     hostSize);
    }

    long endTime = faabric::util::getGlobalClock().epochMillis();
    int migrationDuration = endTime - startTime;

    std::set<std::string> oldHostSet, newHostSet;
    for (const auto& [func, op] : preOperatorsMap) {
        for (const auto& [host, _] : op.weightDist)
            oldHostSet.insert(host);
    }
    for (const auto& [func, op] : scheduledOperatorsMap) {
        for (const auto& [host, _] : op.weightDist)
            newHostSet.insert(host);
    }
    migrationDurations[curVersion] = { migrationDuration,
                                       (int)oldHostSet.size(),
                                       (int)newHostSet.size() };
    lastSyncCost = syncCost;

    SPDLOG_INFO("Planner distributes state info finished");
}

int Planner::doRescheduleMessages()
{
    SPDLOG_DEBUG("Planner starts reschedule messages");

    // Gather all messages from scheduledMsgsMap into a vector.
    std::vector<std::unique_ptr<faabric::Message>> messages;
    for (auto& [host, msgList] : state.scheduledMsgsMap) {
        // Move each message into our vector.
        for (auto& msg : msgList) {
            messages.push_back(std::move(msg));
        }
        msgList.clear();
    }
    state.scheduledMsgsMap.clear();

    if (messages.empty()) {
        SPDLOG_DEBUG("No messages to reschedule.");
        return 0;
    }
    int rescheduled = static_cast<int>(messages.size());

    // Recalculate scheduling decisions using the updated batch scheduler host
    // map.
    auto newHosts =
      stateAwareScheduler->scheduleMessagesBatch(state.activeHosts, messages);

    // Re-enqueue the messages: this sets a new planner pop time and assigns
    // them to the new hosts.
    doEnqueueSchedMessages(newHosts, std::move(messages));
    return rescheduled;
}

bool Planner::resetParameter(
  const faabric::planner::ResetStreamParameterRequest& req)
{
    const std::string& key = req.parameter();
    const int32_t value = req.value();

    static const std::unordered_set<std::string> plannerParams = {
        "is_outputting",
        "is_warmup",
        "auto_scaling_enabled",
        "num_hosts_scheduled",
        "runtime_reconfig_period",
        "max_inflight_reqs",
        "max_waiting_queue_size",
        "worker_queue_num_threshold",
        "worker_queue_time_threshold",
        "planner_queue_size_threshold",
        "planner_queue_age_threshold",
        "coeff_c",
        "coeff_a",
        "coeff_b",
        "coeff_g",
        "coeff_param_fix",
        "rls_lambda",
        "rls_p",
        "rls_w_ema",
        "rls_y_norm",
        "rls_chain_norm",
        "rls_remote_norm",
        "rls_host_norm",
        "periodic_reschedule_interval",
        "input_rate_stability_window",
        "input_rate_deviation",
        "worker_load_headroom",
        "capacity_search_tol",
        "exec_budget_growth_cap",
        "soft_affinity_ws",
        "soft_affinity_wb",
        "nl_min_fit_samples",
        "clast_placement",
        "faasflow_adaptive_hosts",
        "faasflow_scale_grace_sec",
        "faasflow_qos_ms",
        "faasflow_degrade_pct",
        "faasflow_repartition_cooldown",
        "faasflow_latency_window",
        "faaspr_net_us",
        "faaspr_cold_start_us",
        "stable_warmup_sec",
        "input_batch_linger_us",
        "input_batch_max",
    };

    faabric::util::FullLock lock(plannerMx);

    if (plannerParams.contains(key)) {
        SPDLOG_INFO("Planner reset parameter {} to {}", key, value);
        if (key == "is_outputting") {
            isOutputting = value == 1;
            SPDLOG_INFO("Planner outputting mode: {}",
                        isOutputting ? "ON" : "OFF");
        } else if (key == "is_warmup") {
            isWarmup.store(value == 1);
            SPDLOG_INFO("Planner warmup mode: {}",
                        isWarmup.load() ? "ON" : "OFF");
        } else if (key == "auto_scaling_enabled") {
            autoScalingEnabled.store(value == 1);
            SPDLOG_INFO("Planner auto-scaling: {}",
                        autoScalingEnabled.load() ? "ON" : "OFF");
        } else if (key == "num_hosts_scheduled") {
            schedHostNum = value;
        } else if (key == "runtime_reconfig_period") {
            runtimeReconfigPeriod = value;
        } else if (key == "max_inflight_reqs") {
            maxInflightApps.store(value);
        } else if (key == "input_batch_linger_us") {
            // How long a round of inputs waits for more before it goes to
            // the workers. 0 (default): at once.
            inputBatchLingerUs.store(std::max(0, value),
                                     std::memory_order_relaxed);
            scheduledWake.notify();
        } else if (key == "input_batch_max") {
            // The most inputs for one worker a round waits for. Default 1024.
            inputBatchMax.store(std::max(1, value), std::memory_order_relaxed);
            scheduledWake.notify();
        } else if (key == "max_waiting_queue_size") {
            maxWaitingQueueSize = value;
        } else if (key == "coeff_param_fix") {
            if (state.applicationMetrics) {
                state.applicationMetrics->setCoeff(key,
                                                   static_cast<double>(value));
            }
        } else if (key == "coeff_c" || key == "coeff_a" || key == "coeff_b" ||
                   key == "coeff_g") {
            if (state.applicationMetrics) {
                state.applicationMetrics->setCoeff(key, req.value_double());
            }
        } else if (key == "rls_lambda" || key == "rls_p" ||
                   key == "rls_w_ema" || key == "rls_y_norm" ||
                   key == "rls_chain_norm" || key == "rls_remote_norm" ||
                   key == "rls_host_norm") {
            if (state.applicationMetrics) {
                state.applicationMetrics->setRlsParam(key, req.value_double());
            }
        } else if (key == "periodic_reschedule_interval") {
            periodicRescheduleIntervalMs = value;
        } else if (key == "input_rate_stability_window") {
            inputRateStabilityWindowMs = value;
        } else if (key == "input_rate_deviation") {
            inputRateDeviationRatio = req.value_double();
        } else if (key == "worker_load_headroom") {
            workerLoadHeadroom = req.value_double();
            if (stateAwareScheduler) {
                stateAwareScheduler->setCapacityHeadroom(workerLoadHeadroom);
            }
            SPDLOG_INFO("Planner worker load headroom set to {:.3f}",
                        workerLoadHeadroom);
        } else if (key == "capacity_search_tol") {
            capacitySearchTol = req.value_double();
            if (stateAwareScheduler) {
                stateAwareScheduler->setCapacitySearchTol(capacitySearchTol);
            }
            SPDLOG_INFO("Planner capacity search tolerance set to {:.1f} req/s",
                        capacitySearchTol);
        } else if (key == "exec_budget_growth_cap") {
            execBudgetGrowthCap = req.value_double();
            if (stateAwareScheduler) {
                stateAwareScheduler->setExecBudgetGrowthCap(
                  execBudgetGrowthCap);
            }
            SPDLOG_INFO("Planner executor budget growth cap set to {:.2f}x",
                        execBudgetGrowthCap);
        } else if (key == "soft_affinity_ws" || key == "soft_affinity_wb") {
            if (key == "soft_affinity_ws") {
                softAffinityWs = req.value_double();
            } else {
                softAffinityWb = req.value_double();
            }
            if (stateAwareScheduler) {
                stateAwareScheduler->setSoftAffinityWeights(softAffinityWs,
                                                            softAffinityWb);
            }
            SPDLOG_INFO(
              "Planner soft affinity weights set to ws={:.2f} wb={:.2f}",
              softAffinityWs,
              softAffinityWb);
        } else if (key == "nl_min_fit_samples") {
            nlMinFitSamples = value;
            if (stateAwareScheduler) {
                stateAwareScheduler->setNlMinFitSamples(nlMinFitSamples);
            }
            SPDLOG_INFO("Planner non-linear min fit samples set to {}",
                        nlMinFitSamples);
        } else if (key == "clast_placement") {
            isClastPlacement = (value == 1);
            if (stateAwareScheduler) {
                stateAwareScheduler->setClastPlacement(isClastPlacement);
            }
            SPDLOG_INFO("Planner CLAST placement for schedule modes 3/4: {}",
                        isClastPlacement ? "ON" : "OFF");
        } else if (key == "faasflow_qos_ms") {
            faasFlowQosMs = std::max(0, static_cast<int>(value));
            SPDLOG_INFO("Planner FaaSFlow QoS target: {} ms",
                        faasFlowQosMs.load());
        } else if (key == "faasflow_degrade_pct") {
            faasFlowDegradePct = std::max(0, static_cast<int>(value));
            SPDLOG_INFO("Planner FaaSFlow degradation threshold: {}%",
                        faasFlowDegradePct.load());
        } else if (key == "faasflow_repartition_cooldown") {
            faasFlowCooldownMs = std::max(0, static_cast<int>(value));
            SPDLOG_INFO("Planner FaaSFlow re-partition cooldown: {} ms",
                        faasFlowCooldownMs.load());
        } else if (key == "faasflow_latency_window") {
            faasFlowLatencyWindowSec = std::max(1, static_cast<int>(value));
            SPDLOG_INFO("Planner FaaSFlow latency window: {} s",
                        faasFlowLatencyWindowSec.load());
        } else if (key == "faasflow_adaptive_hosts") {
            // Mode 3: 0 re-partitions over every worker, as FaaSFlow does;
            // 1 over the count the input rate needs at the throughput per
            // worker seen at saturation; 2 over as few as keep up, scaled
            // with the load (StateAwareScheduler::setFaaSFlowAdaptiveHosts).
            if (stateAwareScheduler) {
                stateAwareScheduler->setFaaSFlowAdaptiveHosts(
                  static_cast<int>(value));
            }
            SPDLOG_INFO("Planner FaaSFlow adaptive worker count: {}",
                        value == 2   ? "scaled with the load"
                        : value == 1 ? "from saturated throughput"
                                     : "OFF");
        } else if (key == "faasflow_scale_grace_sec") {
            // Mode 3, faasflow_adaptive_hosts 2: how long after the first
            // partition the worker count is first scaled.
            if (stateAwareScheduler) {
                stateAwareScheduler->setFaaSFlowScaleGraceSec(
                  static_cast<int>(value));
            }
            SPDLOG_INFO("Planner FaaSFlow scaling grace: {} s",
                        std::max(0, static_cast<int>(value)));
        } else if (key == "faaspr_net_us") {
            // Mode 14: cost of one cross-worker chained call, weighting the
            // edges of FaaSPR's grouping.
            if (stateAwareScheduler) {
                stateAwareScheduler->setFaaSPRNetUs(value);
            }
            SPDLOG_INFO("Planner FaaSPR cross-worker call cost: {} us", value);
        } else if (key == "faaspr_cold_start_us") {
            // Mode 14: worth of keeping an instance where it was, in place of
            // the paper's cold start.
            if (stateAwareScheduler) {
                stateAwareScheduler->setFaaSPRColdStartUs(value);
            }
            SPDLOG_INFO("Planner FaaSPR instance reuse worth: {} us", value);
        } else if (key == "stable_warmup_sec") {
            // Experiments: the *Stable latencies leave out the first this
            // many seconds of a run.
            if (state.applicationMetrics) {
                state.applicationMetrics->setStableWarmupSec(value);
            }
        } else if (state.applicationMetrics &&
                   state.applicationMetrics->setThreshold(key, value)) {
            // threshold keys handled inside ApplicationMetrics
        }
        return true;
    }
    if (key == "persistent_lock") {
        bool lockVal = (value == 1);
        faabric::state::getGlobalState().resetPersistentLockState();
        faabric::state::getGlobalState().persistentLock = lockVal;
        SPDLOG_INFO("Persistent lock: {}", lockVal ? "ON" : "OFF");
    }
    if (key == "schedule_mode") {
        // Schedule Mode 0: CLAST.
        // Schedule Mode 3: FaaSFlow Scheduler.
        // Schedule Mode 4: Zhang et al. Scheduler.
        // Scheduler Mode 7: Centralized Scheduler With FaaSFlow
        SPDLOG_INFO("Planner reset schedule mode to {}", value);
        stateAwareScheduler->setScheduleMode(value);
        // Re-push the CLAST-placement flag: it may have been set before the
        // scheduler existed, and it only takes effect for modes 3 and 4.
        stateAwareScheduler->setClastPlacement(isClastPlacement);
        // Pheromone runs as ModeFlux; see ModePheromone.
        scheduleMode = value == batch_scheduler::ModePheromone
                         ? batch_scheduler::ModeFlux
                         : value;
        if (state.applicationMetrics) {
            state.applicationMetrics->setCoeffEstimatorEnabled(
              coeffEstimatorUsedBy(scheduleMode));
        }
    }
    if (key == "dispatch_period") {
        dispatchPeriod = value;
    }
    if (key == "runtime_reconfig") {
        stateAwareScheduler->setRuntimeReconfig(value == 1);
    }
    if (key == "max_executors") {
        // Worker-side parameter (still forwarded below); keep a copy as the
        // per-worker executor capacity for the mode-4 model (one executor =
        // one CPU).
        maxExecutorsPerWorker = value;
        if (stateAwareScheduler) {
            stateAwareScheduler->setMaxExecutorsPerWorker(value);
        }
        SPDLOG_INFO("Planner per-worker executor capacity set to {}", value);
    }
    if (key == "alpha") {
        double newAlpha = value / 1000.0;
        SPDLOG_INFO("Alpha is set to {}", newAlpha);
        stateAwareScheduler->setAlpha(newAlpha);
    }
    if (key == "flux_local_queue_limit" || key == "flux_offload_margin") {
        // ModeFlux routes stateless requests by expected wait now; these
        // queue-length thresholds are gone. Still accepted so existing
        // experiment scripts keep working.
        SPDLOG_WARN("{} is no longer used by ModeFlux; ignored", key);
    }
    if (key == "flux_partition_shards") {
        if (stateAwareScheduler) {
            stateAwareScheduler->setFluxPartitionShards(value);
        }
        SPDLOG_INFO("Flux partitioned shard count set to {}", value);
    }
    if (key == "flux_disable") {
        // Experiments only: mechanisms switched off (kFluxDisable* bits).
        int kept =
          value & batch_scheduler::StateAwareScheduler::kFluxDisableAll;
        if (stateAwareScheduler) {
            kept = stateAwareScheduler->setFluxDisable(value);
        }
        if (kept != value) {
            SPDLOG_WARN("flux_disable {}: bits {} are no mechanism; ignored",
                        value,
                        value & ~kept);
        }
        SPDLOG_INFO("Flux disabled mechanisms set to {}", kept);
    }
    if (key == "flux_admit_wait_ms" || key == "flux_busy_wait_ms") {
        // ModeFlux: the admission window (ms): inputs are routed to a worker
        // only while it would start them within it. Workers take it too.
        // Default 20; flux_busy_wait_ms is the old name.
        if (stateAwareScheduler) {
            stateAwareScheduler->setFluxAdmitWaitMs(value);
        }
        SPDLOG_INFO("Flux admission window set to {} ms", value);
    }
    if (key == "flux_merge") {
        // ModeFlux: whether the planner advises merges. Default 1 (on).
        if (stateAwareScheduler) {
            stateAwareScheduler->setFluxMergeEnabled(value != 0);
        }
        SPDLOG_INFO("Flux merges {}", value != 0 ? "on" : "off");
    }
    if (key == "flux_saturated_occupancy_pct") {
        // ModeFlux: workers measure their capacity only above this
        // occupancy; the planner never merges a target past it. Default 70.
        if (stateAwareScheduler) {
            stateAwareScheduler->setFluxMergeMaxLoadPct(value);
        }
        SPDLOG_INFO("Flux merge load cap set to {}%", value);
    }
    if (key == "flux_advice_spare_targets") {
        // ModeFlux: how many spare targets every worker claims in the
        // advice, besides those covering its excess. Default 3.
        if (stateAwareScheduler) {
            stateAwareScheduler->setFluxSpareTargets(value);
        }
        SPDLOG_INFO("Flux advice spare targets set to {}", value);
    }
    if (key == "pheromone_local_state") {
        // Pheromone (schedule_mode 13), a baseline: 1 gives it Flux's state
        // and leaves it only its routing of stateless requests. Workers take
        // it too.
        if (stateAwareScheduler) {
            stateAwareScheduler->setPheromoneLocalState(value != 0);
        }
        SPDLOG_INFO("Pheromone with Flux's state: {}",
                    value != 0 ? "ON" : "OFF");
    }
    if (key == "flux_static_placement") {
        // Experiments only: 0 home, 1 spread, 2 by operator.
        if (stateAwareScheduler) {
            stateAwareScheduler->setFluxStaticPlacement(value);
        }
        SPDLOG_INFO("Flux static placement set to {}", value);
    }

    // Forward to worker hosts
    auto reqPtr =
      std::make_shared<faabric::planner::ResetStreamParameterRequest>(req);
    auto availableHosts = getAvailableHosts(true);
    for (const auto& host : availableHosts) {
        SPDLOG_INFO(
          "Planner reset {} parameter {} to {}", host->ip(), key, value);
        faabric::scheduler::getFunctionCallClient(host->ip())
          ->resetParameter(reqPtr);
    }

    SPDLOG_DEBUG("Planner reschedules messages done");
    return true;
}

void Planner::evaluateFaaSFlowRepartition()
{
    int qosMs = faasFlowQosMs.load();
    int degradePct = faasFlowDegradePct.load();
    if (scheduleMode != 3 || (qosMs <= 0 && degradePct <= 0) ||
        !stateAwareScheduler || !state.applicationMetrics || isOutputting ||
        isWarmup.load()) {
        return;
    }

    // Judge only seconds that lie wholly after the last re-plan: the ones
    // before it measured the old partition, or the pause itself.
    int64_t nowMs = faabric::util::getGlobalClock().epochMillis();
    int windowSec = faasFlowLatencyWindowSec.load();
    int64_t sinceMs = nowMs - lastRescheduleEndMs.load();
    if (sinceMs < static_cast<int64_t>(windowSec + 1) * 1000) {
        return;
    }
    auto [latencyUs, finished] =
      state.applicationMetrics->getWindowLatencyUs(windowSec);
    if (finished <= 0) {
        return;
    }

    // What the current partition has shown it can do: its best window.
    double referenceUs = faasFlowReferenceLatencyUs.load();
    if (referenceUs <= 0 || latencyUs < referenceUs) {
        referenceUs = latencyUs;
        faasFlowReferenceLatencyUs = referenceUs;
    }
    if (sinceMs < faasFlowCooldownMs.load()) {
        return;
    }

    std::string trigger;
    double referenceMs = 0;
    if (qosMs > 0 && latencyUs > qosMs * 1000.0) {
        trigger = "qos";
        referenceMs = qosMs;
    } else if (degradePct > 0 &&
               latencyUs > referenceUs * (1.0 + degradePct / 100.0)) {
        trigger = "degradation";
        referenceMs = referenceUs / 1000.0;
    }
    if (trigger.empty()) {
        return;
    }

    // Over every registered worker: a re-plan narrows the active set to the
    // workers it used, and the next one must be free to spread again.
    int hostNum = 0;
    {
        faabric::util::SharedLock lock(plannerMx);
        hostNum = static_cast<int>(state.hostMap.size());
    }
    SPDLOG_INFO("Planner starts a FaaSFlow partition iteration on {}: "
                "latency {:.1f} ms over the last {} s against {:.1f} ms",
                trigger,
                latencyUs / 1000.0,
                windowSec,
                referenceMs);
    rescheduleApp(0, hostNum, trigger, latencyUs / 1000.0, referenceMs);
}

void Planner::rescheduleApp(int rescheduleMode,
                            int hostNum,
                            const std::string& trigger,
                            double triggerLatencyMs,
                            double triggerReferenceMs)
{
    SPDLOG_INFO("Planner reschedules application");
    auto& clock = faabric::util::getGlobalClock();
    lastPeriodicRescheduleMs = clock.epochMillis();
    // rescheduleMode == 0 means reschedule immediately.
    // rescheduleMode == 1 means wait until all running messages are finished.

    RescheduleRecord record;
    record.mode = rescheduleMode;
    record.trigger = trigger;
    record.triggerLatencyMs = triggerLatencyMs;
    record.triggerReferenceMs = triggerReferenceMs;
    record.startMs = lastPeriodicRescheduleMs;
    record.inFlightInputs = getInFlightAppsSize();

    faabric::util::FullLock lock(plannerMx);
    // From here on the planner schedules nothing.
    int64_t lockedMs = clock.epochMillis();
    record.lockWaitMs = lockedMs - record.startMs;

    // ModeFlux always runs on the whole cluster; see registerApp. So does
    // FaaSFlow scaled with the load, which picks how many of them it uses:
    // the workers the last partition left active are too few to grow on.
    if (scheduleMode == batch_scheduler::ModeFlux ||
        (scheduleMode == 3 &&
         stateAwareScheduler->getFaaSFlowAdaptiveHosts() == 2)) {
        state.activeHosts = convertToHostMap(state.hostMap);
    } else if (hostNum > 0 && hostNum <= (int)state.hostMap.size()) {
        state.activeHosts = faabric::util::getFirstNElements(
          convertToHostMap(state.hostMap), hostNum);
        schedHostNum = hostNum;
    }

    // If reschedule mode is 1, we want to wait until no inflight requests and
    // clear the state. It happens during the pre-warm phase.
    if (rescheduleMode == 1) {
        // Wait until all in-flight apps are finished
        while (getInFlightAppsSize() > 0) {
            SPDLOG_DEBUG(
              "Waiting for in-flight apps to finish before rescheduling");
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    }

    // ModeFlux under a static placement, after the warm-up: place the state
    // again, by the work each operator showed. Nothing is in flight, so
    // nothing moves: the workers drop what they hold (initialize below) and
    // start again empty, as the pinning modes do here.
    if (scheduleMode == batch_scheduler::ModeFlux && rescheduleMode == 1 &&
        state.applicationMetrics) {
        stateAwareScheduler->replaceStaticStateFlux(
          state.activeHosts, state.applicationMetrics->getOpExecutorTimeUs());
    }

    // Update the application node processed tuples.
    // Fetch the workload from metrics at first.
    auto operatorWorkloadMap = state.applicationMetrics->getOptWorkloads();
    auto edgeWeightMap = state.applicationMetrics->getEdgeWeightMap();

    auto preOperatorsMap = stateAwareScheduler->getScheduledOperatorsMap();
    // The drain above (mode 1) is waiting, not planning.
    int64_t planStartUs = clock.epochMicros();
    int64_t planStartMs = planStartUs / 1000;
    // Update the processed tuples.
    stateAwareScheduler->updateApp(operatorWorkloadMap, edgeWeightMap);
    stateAwareScheduler->rescheduleApp(state.activeHosts,
                                       state.applicationMetrics.get());

    if (scheduleMode == 3 || scheduleMode == 0 ||
        (isClastPlacement && scheduleMode == 4)) {
        std::set<std::string> usedIps;
        for (const auto& [func, op] :
             stateAwareScheduler->getScheduledOperatorsMap()) {
            for (const auto& [ip, _] : op.weightDist)
                usedIps.insert(ip);
        }
        faabric::batch_scheduler::HostMap newActiveHosts;
        for (const auto& [ip, host] : state.activeHosts) {
            if (usedIps.count(ip))
                newActiveHosts[ip] = host;
        }
        if (!newActiveHosts.empty()) {
            state.activeHosts = newActiveHosts;
            schedHostNum = static_cast<int>(newActiveHosts.size());
            SPDLOG_INFO("Adaptive: activeHosts updated to {} workers",
                        schedHostNum);
        }
    }

    SPDLOG_INFO("Planner reschedules application done");

    // Reschedule the states and messages in queue
    // stateAwareScheduler->updateReqDist();
    int curVersion = migrationVersion++;
    bool initialize = (rescheduleMode == 1) ? true : false;
    int64_t distributeStartMs = clock.epochMillis();
    doDistributeStatesInfo(curVersion, preOperatorsMap, initialize);
    int64_t requeueStartMs = clock.epochMillis();
    record.plannerRequeued = doRescheduleMessages();
    // Migration: from starting the plan until everything runs again. A
    // worker replies only once it has sent and taken in its state and
    // requests and resumed executing, and the planner schedules again from
    // here, so this is after both.
    int64_t doneUs = clock.epochMicros();
    int64_t doneMs = doneUs / 1000;
    record.migrationMs = (doneUs - planStartUs) / 1000.0;

    record.version = curVersion;
    record.planMs = distributeStartMs - planStartMs;
    record.distributeMs = requeueStartMs - distributeStartMs;
    record.requeueMs = doneMs - requeueStartMs;
    record.pauseMs = doneMs - lockedMs;
    record.workers = lastSyncCost;

    // How much of the placement changed: operators on a different set of
    // workers, and the weight now on a worker that did not carry it.
    {
        auto newOperatorsMap = stateAwareScheduler->getScheduledOperatorsMap();
        std::set<std::string> oldHostSet, newHostSet;
        double totalWeight = 0;
        double movedWeight = 0;
        for (const auto& [func, op] : newOperatorsMap) {
            record.operators++;
            auto preIt = preOperatorsMap.find(func);
            bool sameHosts = preIt != preOperatorsMap.end() &&
                             preIt->second.weightDist.size() ==
                               op.weightDist.size();
            for (const auto& [host, weight] : op.weightDist) {
                newHostSet.insert(host);
                double before = 0;
                if (preIt != preOperatorsMap.end()) {
                    auto hostIt = preIt->second.weightDist.find(host);
                    if (hostIt != preIt->second.weightDist.end()) {
                        before = hostIt->second;
                    } else {
                        sameHosts = false;
                    }
                }
                totalWeight += weight;
                movedWeight += std::max(0.0, weight - before);
            }
            if (!sameHosts) {
                record.operatorsMoved++;
            }
        }
        for (const auto& [func, op] : preOperatorsMap) {
            for (const auto& [host, weight] : op.weightDist) {
                oldHostSet.insert(host);
            }
        }
        record.weightMoved = totalWeight > 0 ? movedWeight / totalWeight : 0;
        record.oldHosts = static_cast<int>(oldHostSet.size());
        record.newHosts = static_cast<int>(newHostSet.size());
    }
    // The new partition starts with a clean record of what it can do.
    lastRescheduleEndMs = doneMs;
    faasFlowReferenceLatencyUs = 0;
    record.placementChanged =
      record.operatorsMoved > 0 || record.weightMoved >= 1e-9;
    bool migratesAll = scheduleMode == batch_scheduler::ModeFaaSFlowAdaptive;
    record.operatorsMigrated =
      migratesAll ? record.operators : record.operatorsMoved;
    if (!record.placementChanged) {
        unchangedReschedules++;
    }
    if (!record.placementChanged && !migratesAll) {
        // Same placement as before: nothing migrated, nothing to count.
        SPDLOG_INFO("Planner reschedule {} ({}) left the placement as it "
                    "was; not counted as a migration",
                    curVersion,
                    trigger);
        if (rescheduleMode == 1) {
            state.applicationMetrics->reset();
        }
        return;
    }
    rescheduleRecords.push_back(record);
    SPDLOG_INFO("Planner reschedule {} migrated {} of {} operators ({} on "
                "other workers) in {:.3f} ms (plan until all execute again), "
                "paused scheduling for {} ms: plan {} / workers {} / requeue "
                "{} ms, {} state bytes and {} requests sent between workers",
                curVersion,
                record.operatorsMigrated,
                record.operators,
                record.operatorsMoved,
                record.migrationMs,
                record.pauseMs,
                record.planMs,
                record.distributeMs,
                record.requeueMs,
                record.workers.sentStateBytes,
                record.workers.sentMessages);

    // If reschedule mode is pre-warm, clear the statistics
    if (rescheduleMode == 1) {
        state.applicationMetrics->reset();
    }
}

void Planner::setPersistentState(const faabric::planner::MapMessage& mapMsg)
{
    faabric::util::FullLock lock(plannerMx);
    auto availableHosts = getAvailableHosts(true);
    auto mapMsgShared = std::make_shared<faabric::planner::MapMessage>(mapMsg);

    for (const auto& host : availableHosts) {
        SPDLOG_INFO("Planner set persistent state to {}", host->ip());
        faabric::scheduler::getFunctionCallClient(host->ip())
          ->setPersistentState(mapMsgShared);
    }
}

std::string Planner::getPersistentStateFromWorker(const std::string& key)
{
    return faabric::state::getGlobalState().readPersistentState(key);
}

void Planner::setPersistentStateFromWorker(
  const faabric::planner::MapMessage& mapMsg)
{
    auto& localState = faabric::state::getGlobalState();
    for (const auto& [k, v] : mapMsg.payload()) {
        std::string key = k;
        std::string val = v;
        localState.writePersistentState(key, val);
    }
}

std::string Planner::outputResult()
{
    faabric::util::FullLock reqStatusLock(state.reqStatusMx);
    isOutputting = true;
    // We have to unlock, since the output operation may take a long time
    auto doc = state.applicationMetrics->getMetrics();
    reqStatusLock.unlock();

    SPDLOG_INFO("Planner fetch worker statistics");

    auto& alloc = doc.GetAllocator();
    rapidjson::Value workerStatsObj(rapidjson::kObjectType);
    rapidjson::Value maxReplicaObj(rapidjson::kObjectType);
    rapidjson::Value migrationDurationsObj(rapidjson::kObjectType);
    // rapidjson::Value allWorkerMetricsObj(rapidjson::kObjectType);

    for (const auto& [ip, host] : state.hostMap) {
        SPDLOG_DEBUG("Planner fetch stats from host {}", ip);
        auto stats =
          faabric::scheduler::getFunctionCallClient(ip)->getWorkerStats();

        SPDLOG_DEBUG("Planner parse replica stats from host {}", ip);
        // ===== instance replicas =====
        rapidjson::Value replicasArr(rapidjson::kArrayType);
        for (const auto& inst : stats->instancereplicas()) {
            rapidjson::Value instObj(rapidjson::kObjectType);
            instObj.AddMember(
              "instanceName",
              rapidjson::Value(inst.instancename().c_str(), alloc).Move(),
              alloc);
            instObj.AddMember("replicas", inst.replicas(), alloc);
            replicasArr.PushBack(instObj, alloc);
        }
        maxReplicaObj.AddMember(
          rapidjson::Value(ip.c_str(), alloc).Move(), replicasArr, alloc);
    }

    for (const auto& [version, record] : migrationDurations) {
        std::string versionStr = std::to_string(version);
        rapidjson::Value k(versionStr.c_str(), alloc);
        rapidjson::Value recordObj(rapidjson::kObjectType);
        recordObj.AddMember("duration", record.duration, alloc);
        recordObj.AddMember("oldHosts", record.oldHosts, alloc);
        recordObj.AddMember("newHosts", record.newHosts, alloc);
        migrationDurationsObj.AddMember(k, recordObj, alloc);
    }

    doc.AddMember("workerStats", workerStatsObj, alloc);
    doc.AddMember("maxReplicaInfo", maxReplicaObj, alloc);
    doc.AddMember("migrationDurations", migrationDurationsObj, alloc);

    // Every re-plan of the application (rescheduleApp), and what they came
    // to over the run. The planner schedules nothing for pause_ms; each
    // worker dispatches nothing for its own pause.
    {
        rapidjson::Value history(rapidjson::kArrayType);
        int64_t pauseSumMs = 0;
        int64_t pauseMaxMs = 0;
        double migrationSumMs = 0;
        double migrationMaxMs = 0;
        int64_t operatorsMigrated = 0;
        int64_t planSumMs = 0;
        int64_t distributeSumMs = 0;
        int64_t requeueSumMs = 0;
        int64_t workerPauseSumUs = 0;
        int64_t workerPauseMaxUs = 0;
        int64_t pauseRoundSumUs = 0;
        int64_t migrateRoundSumUs = 0;
        int64_t resumeRoundSumUs = 0;
        int64_t workerReports = 0;
        int64_t stateBytes = 0;
        int64_t sentStateBytes = 0;
        int64_t queuedMessages = 0;
        int64_t sentMessages = 0;
        int64_t plannerRequeued = 0;
        int64_t operatorsMoved = 0;
        double weightMoved = 0;
        int counted = 0;
        int byQos = 0;
        int byDegradation = 0;
        int byEndpoint = 0;
        int64_t firstStartMs = 0;
        int64_t lastStartMs = 0;
        for (const auto& r : rescheduleRecords) {
            rapidjson::Value o(rapidjson::kObjectType);
            o.AddMember("version", r.version, alloc);
            o.AddMember("mode", r.mode, alloc);
            o.AddMember(
              "trigger", rapidjson::Value(r.trigger.c_str(), alloc).Move(), alloc);
            o.AddMember("trigger_latency_ms", r.triggerLatencyMs, alloc);
            o.AddMember("trigger_reference_ms", r.triggerReferenceMs, alloc);
            o.AddMember("start_ms", r.startMs, alloc);
            o.AddMember("lock_wait_ms", r.lockWaitMs, alloc);
            o.AddMember("migration_ms", r.migrationMs, alloc);
            o.AddMember("pause_ms", r.pauseMs, alloc);
            o.AddMember("plan_ms", r.planMs, alloc);
            o.AddMember("distribute_ms", r.distributeMs, alloc);
            o.AddMember("requeue_ms", r.requeueMs, alloc);
            o.AddMember("inflight_inputs", r.inFlightInputs, alloc);
            o.AddMember("planner_requeued", r.plannerRequeued, alloc);
            o.AddMember("operators", r.operators, alloc);
            o.AddMember("operators_migrated", r.operatorsMigrated, alloc);
            o.AddMember("operators_moved", r.operatorsMoved, alloc);
            o.AddMember("weight_moved", r.weightMoved, alloc);
            o.AddMember("placement_changed", r.placementChanged, alloc);
            o.AddMember("old_hosts", r.oldHosts, alloc);
            o.AddMember("new_hosts", r.newHosts, alloc);
            o.AddMember("workers_reported", r.workers.workers, alloc);
            o.AddMember("workers_failed", r.workers.failedWorkers, alloc);
            o.AddMember("worker_pause_ms_mean",
                        r.workers.workers > 0
                          ? r.workers.workerPauseUsSum / 1000.0 /
                              r.workers.workers
                          : 0.0,
                        alloc);
            o.AddMember(
              "worker_pause_ms_max", r.workers.workerPauseUsMax / 1000.0, alloc);
            o.AddMember(
              "worker_pack_ms_max", r.workers.packUsMax / 1000.0, alloc);
            o.AddMember(
              "worker_send_ms_max", r.workers.sendUsMax / 1000.0, alloc);
            o.AddMember(
              "worker_wait_ms_max", r.workers.waitUsMax / 1000.0, alloc);
            // The re-plan's three rounds: every worker stopped, migrated,
            // resumed; and the longest any took to stop.
            o.AddMember(
              "pause_round_ms", r.workers.pausePhaseUs / 1000.0, alloc);
            o.AddMember(
              "migrate_round_ms", r.workers.migratePhaseUs / 1000.0, alloc);
            o.AddMember(
              "resume_round_ms", r.workers.resumePhaseUs / 1000.0, alloc);
            o.AddMember(
              "worker_drain_ms_max", r.workers.drainUsMax / 1000.0, alloc);
            o.AddMember("state_bytes", r.workers.stateBytes, alloc);
            o.AddMember("sent_state_bytes", r.workers.sentStateBytes, alloc);
            o.AddMember("queued_requests", r.workers.queuedMessages, alloc);
            o.AddMember("sent_requests", r.workers.sentMessages, alloc);
            history.PushBack(o, alloc);

            // The summary leaves out drains (mode 1): they wait for the
            // cluster to empty, which is no cost of re-planning.
            if (r.mode != 0) {
                continue;
            }
            if (counted == 0) {
                firstStartMs = r.startMs;
            }
            lastStartMs = r.startMs;
            counted++;
            if (r.trigger == "qos") {
                byQos++;
            } else if (r.trigger == "degradation") {
                byDegradation++;
            } else {
                byEndpoint++;
            }
            pauseSumMs += r.pauseMs;
            pauseMaxMs = std::max(pauseMaxMs, r.pauseMs);
            migrationSumMs += r.migrationMs;
            migrationMaxMs = std::max(migrationMaxMs, r.migrationMs);
            operatorsMigrated += r.operatorsMigrated;
            planSumMs += r.planMs;
            distributeSumMs += r.distributeMs;
            requeueSumMs += r.requeueMs;
            workerPauseSumUs += r.workers.workerPauseUsSum;
            workerPauseMaxUs =
              std::max(workerPauseMaxUs, r.workers.workerPauseUsMax);
            pauseRoundSumUs += r.workers.pausePhaseUs;
            migrateRoundSumUs += r.workers.migratePhaseUs;
            resumeRoundSumUs += r.workers.resumePhaseUs;
            workerReports += r.workers.workers;
            stateBytes += r.workers.stateBytes;
            sentStateBytes += r.workers.sentStateBytes;
            queuedMessages += r.workers.queuedMessages;
            sentMessages += r.workers.sentMessages;
            plannerRequeued += r.plannerRequeued;
            operatorsMoved += r.operatorsMoved;
            weightMoved += r.weightMoved;
        }
        doc.AddMember("rescheduleHistory", history, alloc);

        rapidjson::Value summary(rapidjson::kObjectType);
        double n = counted > 0 ? static_cast<double>(counted) : 1.0;
        double periodMs = counted > 1
                            ? static_cast<double>(lastStartMs - firstStartMs) /
                                (counted - 1)
                            : 0.0;
        summary.AddMember("reschedules", counted, alloc);
        summary.AddMember("triggered_by_qos", byQos, alloc);
        summary.AddMember("triggered_by_degradation", byDegradation, alloc);
        summary.AddMember("triggered_by_endpoint", byEndpoint, alloc);
        // Left out of everything else here.
        summary.AddMember("unchanged_placements", unchangedReschedules, alloc);
        summary.AddMember("period_ms_mean", periodMs, alloc);
        summary.AddMember("migration_ms_mean", migrationSumMs / n, alloc);
        summary.AddMember("migration_ms_max", migrationMaxMs, alloc);
        summary.AddMember(
          "operators_migrated_mean", operatorsMigrated / n, alloc);
        summary.AddMember("pause_ms_mean", pauseSumMs / n, alloc);
        summary.AddMember("pause_ms_max", pauseMaxMs, alloc);
        summary.AddMember("pause_ms_total", pauseSumMs, alloc);
        summary.AddMember(
          "pause_share", periodMs > 0 ? pauseSumMs / n / periodMs : 0.0, alloc);
        summary.AddMember("plan_ms_mean", planSumMs / n, alloc);
        summary.AddMember("distribute_ms_mean", distributeSumMs / n, alloc);
        summary.AddMember("requeue_ms_mean", requeueSumMs / n, alloc);
        summary.AddMember("worker_pause_ms_mean",
                          workerReports > 0
                            ? workerPauseSumUs / 1000.0 / workerReports
                            : 0.0,
                          alloc);
        summary.AddMember(
          "worker_pause_ms_max", workerPauseMaxUs / 1000.0, alloc);
        summary.AddMember(
          "pause_round_ms_mean", pauseRoundSumUs / 1000.0 / n, alloc);
        summary.AddMember(
          "migrate_round_ms_mean", migrateRoundSumUs / 1000.0 / n, alloc);
        summary.AddMember(
          "resume_round_ms_mean", resumeRoundSumUs / 1000.0 / n, alloc);
        summary.AddMember("operators_moved_mean", operatorsMoved / n, alloc);
        summary.AddMember("weight_moved_mean", weightMoved / n, alloc);
        summary.AddMember("state_bytes_mean", stateBytes / n, alloc);
        summary.AddMember("sent_state_bytes_mean", sentStateBytes / n, alloc);
        summary.AddMember("queued_requests_mean", queuedMessages / n, alloc);
        summary.AddMember("sent_requests_mean", sentMessages / n, alloc);
        summary.AddMember("planner_requeued_mean", plannerRequeued / n, alloc);
        doc.AddMember("rescheduleSummary", summary, alloc);
    }
    // doc.AddMember("allWorkerMetrics", allWorkerMetricsObj, alloc);

    isOutputting = false;
    // Scheduling and dispatching paused while outputting: resume them.
    inputWake.notify();
    scheduledWake.notify();
    // Write out the JSON document to a string.
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    doc.Accept(writer);
    return buffer.GetString();
}

std::map<std::string, std::unique_ptr<faabric::WorkerStats>>
Planner::fetchWorkerStatsAsync(const std::vector<std::string>& targetIps,
                               const faabric::WorkerRuntimeStatsRequest& req)
{
    std::map<std::string, std::unique_ptr<faabric::WorkerStats>> results;
    std::mutex resultsMutex;
    std::vector<std::future<void>> futures;
    for (const auto& ip : targetIps) {
        try {
            futures.emplace_back(std::async(
              std::launch::async, [&results, &resultsMutex, &req, ip]() {
                  try {
                      //   SPDLOG_DEBUG("Fetching runtime stats from host {}",
                      //   ip);
                      auto stats = faabric::scheduler::getFunctionCallClient(ip)
                                     ->getWorkerRuntimeStats(req);
                      std::lock_guard<std::mutex> lock(resultsMutex);
                      results[ip] = std::move(stats);
                  } catch (const std::exception& e) {
                      SPDLOG_ERROR(
                        "Failed to fetch runtime stats from host {}: {}",
                        ip,
                        e.what());
                  } catch (...) {
                      SPDLOG_ERROR(
                        "Unknown exception fetching runtime stats from host {}",
                        ip);
                  }
              }));
        } catch (const std::exception& e) {
            SPDLOG_ERROR(
              "Failed to spawn async thread for {}: {}", ip, e.what());
        }
    }
    // SPDLOG_DEBUG("All async tasks for fetching stats have been launched");
    for (auto& fut : futures) {
        try {
            if (fut.valid()) {
                fut.get();
            }
        } catch (const std::exception& e) {
            SPDLOG_ERROR("Async task threw an exception during get(): {}",
                         e.what());
        } catch (...) {
            SPDLOG_ERROR("Unknown exception during async task get()");
        }
    }
    return results;
}

// This is a function updating runtime statistics periodically.
void Planner::updateRuntimeStats()
{
    // Stats fetched from all workers in the previous round, sent back to
    // every worker with the next fetch. Only touched by this thread.
    faabric::WorkerRuntimeStatsRequest lastRoundStats;
    uint64_t statsGeneration = flushGeneration.load();

    while (!stopThreadTimer) {
        std::this_thread::sleep_for(
          std::chrono::milliseconds(runtimeReconfigPeriod));

        if (stopThreadTimer) {
            break;
        }

        // A flush since the last round: what that round fetched belongs to
        // the old run. Flushes take reconfigMx, which a fetch holds
        // throughout, so no flush can land in the middle of one.
        uint64_t currentGeneration = flushGeneration.load();
        if (currentGeneration != statsGeneration) {
            lastRoundStats.Clear();
            statsGeneration = currentGeneration;
        }

        SPDLOG_TRACE("Planner starts fetching runtime stats from workers");

        // Scope reconfigMx to fetch + process only.
        // Must NOT hold reconfigMx when acquiring plannerMx (scaling decision),
        // because flushExecutors/flushSchedulingState acquire plannerMx →
        // reconfigMx in that order — the opposite would deadlock.

        // Snapshot the registered workers before taking reconfigMx. This
        // also prunes the hosts that have timed out, so we only issue RPCs to
        // responsive workers.
        std::vector<std::string> targetIps;
        for (const auto& host : getAvailableHosts()) {
            targetIps.push_back(host->ip());
        }

        if (targetIps.empty()) {
            SPDLOG_TRACE("No registered workers to fetch runtime stats from");
            lastRoundStats.Clear();
        } else {
            faabric::util::FullLock rflock(reconfigMx);
            // ModeFlux: what the round costs -- the same request goes to
            // every worker, each sends its stats back.
            FluxControlPlaneRound round;
            int64_t roundStartUs =
              faabric::util::getGlobalClock().epochMicros();
            round.workers = static_cast<int>(targetIps.size());
            round.bytesOut =
              static_cast<int64_t>(lastRoundStats.ByteSizeLong()) *
              static_cast<int64_t>(targetIps.size());
            auto results = fetchWorkerStatsAsync(targetIps, lastRoundStats);
            for (const auto& [ip, stats] : results) {
                if (stats) {
                    round.bytesIn +=
                      static_cast<int64_t>(stats->ByteSizeLong());
                }
            }

            if (state.applicationMetrics) {
                state.applicationMetrics->recordWorkerMetrics(results);
            }

            lastRoundStats.Clear();
            auto& clusterStats = *lastRoundStats.mutable_clusterstats();
            for (auto& [ip, stats] : results) {
                clusterStats[ip] = std::move(*stats);
            }

            // The planner routes requests itself, so hand its scheduler the
            // same cluster view the workers get piggybacked next round.
            if (stateAwareScheduler) {
                std::map<std::string, faabric::WorkerStats> schedStats;
                for (const auto& [ip, stats] : clusterStats) {
                    schedStats[ip] = stats;
                }
                int64_t snapshotStartNs = faabric::util::getCpuTimeNano();
                stateAwareScheduler->setClusterWorkerStats(
                  std::move(schedStats));
                round.snapshotCpuNs =
                  faabric::util::getCpuTimeNano() - snapshotStartNs;

                // ModeFlux: advise every worker behind where to send what it
                // cannot get through before the next round, and those holding
                // part of an operator that now fits on one worker to hand it
                // over. Goes out with the next fetch, alongside these stats.
                // Plain Pheromone moves nothing, so has no advice to give.
                if (scheduleMode == batch_scheduler::ModeFlux &&
                    stateAwareScheduler->fluxOwnsUnits()) {
                    auto snapshot = stateAwareScheduler->getClusterSnapshot();
                    int64_t offloadStartNs = faabric::util::getCpuTimeNano();
                    auto plans = stateAwareScheduler->planFluxOffload(
                      *snapshot, runtimeReconfigPeriod * 1000.0);
                    int64_t mergeStartNs = faabric::util::getCpuTimeNano();
                    stateAwareScheduler->planFluxMerges(plans);
                    round.offloadCpuNs = mergeStartNs - offloadStartNs;
                    round.mergeCpuNs =
                      faabric::util::getCpuTimeNano() - mergeStartNs;
                    auto& outPlans = *lastRoundStats.mutable_fluxoffloadplans();
                    for (auto& [ip, plan] : plans) {
                        outPlans[ip] = std::move(plan);
                    }
                }
            }

            if (scheduleMode == batch_scheduler::ModeFlux &&
                state.applicationMetrics) {
                round.wallUs =
                  faabric::util::getGlobalClock().epochMicros() - roundStartUs;
                state.applicationMetrics->recordFluxControlPlane(round);
            }
        }

        // Capture planner-level waiting queue snapshot.
        if (state.applicationMetrics) {
            int qSize = (int)waitingMessageQueue.size();
            int64_t qAgeMicros = 0;
            // Read under the queue's lock: once dequeued, the message is
            // swapped out by the dispatcher.
            int64_t enqueuedAt =
              waitingMessageQueue
                .read_front(
                  [](const std::shared_ptr<faabric::Message>& msg) -> int64_t {
                      const auto& metrics = msg->metricrecorder();
                      auto it = metrics.find(PLANNER_ENQUEUE_TIME_KEY);
                      return it != metrics.end() ? it->second : 0;
                  })
                .value_or(0);
            if (enqueuedAt > 0) {
                int64_t nowMicros =
                  faabric::util::getGlobalClock().epochMicros();
                qAgeMicros = std::max<int64_t>(0, nowMicros - enqueuedAt);
            }
            state.applicationMetrics->recordQueueSnapshot(qSize, qAgeMicros);
        }

        // FaaSFlow: a partition iteration of the planner's own, if the
        // workflow has degraded or violates its QoS. No lock is held here.
        evaluateFaaSFlowRepartition();
    }
}

int Planner::computeTargetHostNum(
  const faabric::planner::ApplicationMetrics::ScalingSignals& signals,
  int currentHostNum,
  int maxHostNum)
{
    // Require a valid C estimate before making any scaling decision.
    if (signals.coeffC <= 0.0 || signals.avgExecTime <= 0.0)
        return currentHostNum;

    double alpha = std::max(0.0, signals.alpha);
    double beta = std::max(0.0, signals.beta);
    double gamma = std::max(0.0, signals.gamma);

    // totalLoad = inputRate + inputRate × chainedMultiplier
    // where chainedMultiplier = chainedOperatorCount / inputOperatorCount
    // (e.g., 1.0 for a two-operator pipeline: A→B, each input creates one
    // chain)
    double totalLoad =
      signals.avgInputRate * signals.chainedMultiplier + signals.avgInputRate;
    if (totalLoad <= 0.0)
        return currentHostNum;

    double R = signals.avgChainedRatio;

    // --- Per-worker feasibility search (preferred) ---------------------------
    // The Binpack layout spreads each operator unevenly across workers, so the
    // observed local/remote ratios and process load differ per worker. Rather
    // than collapsing to one average capacity, simulate the Binpack placement
    // at each candidate N and require *every* worker's predicted CPU load to
    // stay within budget C (with headroom). This captures the load imbalance
    // the aggregate model below cannot. Pick the smallest feasible N.
    if (stateAwareScheduler) {
        const double budget = signals.coeffC * workerLoadHeadroom;
        int hi = std::max(1, maxHostNum);
        bool predictionUsable = false;
        for (int n = 1; n <= hi; ++n) {
            auto loads = stateAwareScheduler->predictBinpackWorkerLoads(
              n, totalLoad, signals.avgExecTime, alpha, beta, gamma, R);
            if (loads.empty()) {
                // Prediction not possible (e.g. before the first reschedule);
                // abandon the per-worker path and fall back to the aggregate
                // model below.
                predictionUsable = false;
                break;
            }
            predictionUsable = true;
            double maxLoad = 0.0;
            for (double l : loads)
                maxLoad = std::max(maxLoad, l);
            if (maxLoad <= budget) {
                SPDLOG_DEBUG(
                  "computeTargetHostNum(per-worker): C={:.0f}us/s, "
                  "budget={:.0f}us/s, totalLoad={:.1f}, R={:.3f} -> targetN={} "
                  "(maxLoad={:.0f}us/s)",
                  signals.coeffC,
                  budget,
                  totalLoad,
                  R,
                  n,
                  maxLoad);
                return n;
            }
        }
        // No N within [1, maxHostNum] keeps every worker under budget: the
        // cluster is saturated, so request the maximum.
        if (predictionUsable) {
            SPDLOG_DEBUG("computeTargetHostNum(per-worker): saturated, "
                         "totalLoad={:.1f} -> targetN={} (maxHostNum)",
                         totalLoad,
                         maxHostNum);
            return std::max(1, maxHostNum);
        }
    }

    // --- Aggregate fallback --------------------------------------------------
    // The capacity model is:
    //   capPerWorker = C / (t_e + alpha × localRatio + beta × remoteRatio)
    // The observed local/remote chained ratios are cluster-size-dependent: as
    // we add workers the Binpack scheduler spreads each operator over more
    // hosts, so chained calls increasingly cross host boundaries (remoteRatio
    // grows, localRatio shrinks). Reusing the *observed* ratios — measured at
    // the current host count — therefore over-estimates capacity at a larger N.
    //
    // Instead we keep the total chained ratio R (an application property,
    // R = avgChainedRatio) fixed and re-derive the local/remote split for each
    // candidate N by simulating the deterministic Binpack split
    // (predictBinpackLocalShare). Because the split depends on N and N depends
    // on the split, iterate to a fixed point.
    // budget = C minus the fixed per-worker host-fanout overhead (gamma per
    // distinct remote dest host). The remaining budget is shared by the
    // throughput-proportional process + chained-call cost.
    auto capacityFor = [&](
                         double budget, double localRatio, double remoteRatio) {
        return budget /
               (signals.avgExecTime + alpha * localRatio + beta * remoteRatio);
    };

    int targetN = std::max(1, std::min(currentHostNum, maxHostNum));
    double localRatio = signals.avgLocalChainedRatio;
    double remoteRatio = signals.avgRemoteChainedRatio;
    double localShare = -1.0;
    double nHosts = 0.0;
    const int maxIter = 8;
    for (int iter = 0; iter < maxIter; ++iter) {
        // Predict the local/remote chained split at the candidate host count.
        localShare = stateAwareScheduler
                       ? stateAwareScheduler->predictBinpackLocalShare(targetN)
                       : -1.0;
        if (localShare >= 0.0 && R > 0.0) {
            localRatio = R * localShare;
            remoteRatio = R * (1.0 - localShare);
        }
        // else: fall back to the observed ratios (best available estimate).

        // Fixed per-worker host overhead at this candidate N. A worker can fan
        // out to at most (targetN - 1) other hosts; use the observed distinct
        // dest-host count as the estimate, capped by that physical bound. (No
        // placement is available on this fallback path, so this is the best
        // estimate we have.)
        nHosts = std::min(static_cast<double>(std::max(0, targetN - 1)),
                          std::max(0.0, signals.avgNumDestHosts));
        double budget = signals.coeffC - gamma * nHosts;
        if (budget <= 0.0) {
            // Host-fanout overhead alone exceeds the CPU budget: the cluster
            // cannot keep up at this size, request the maximum.
            return std::max(1, maxHostNum);
        }

        double capPerWorker = capacityFor(budget, localRatio, remoteRatio);
        if (capPerWorker <= 0.0)
            return currentHostNum;

        int newN = std::max(
          1,
          std::min(static_cast<int>(std::ceil(totalLoad / capPerWorker)),
                   maxHostNum));
        if (newN == targetN)
            break;
        targetN = newN;
    }

    SPDLOG_DEBUG(
      "computeTargetHostNum: C={:.0f}us/s, alpha={:.3f}, "
      "beta={:.3f}, gamma={:.1f}, nHosts={:.1f}, execTime={:.1f}us, "
      "R={:.3f}, localShare={:.3f}, localRatio={:.3f}, "
      "remoteRatio={:.3f}, inputRate={:.1f}, chainedMultiplier={:.2f}, "
      "totalLoad={:.1f} -> targetN={}",
      signals.coeffC,
      signals.alpha,
      signals.beta,
      gamma,
      nHosts,
      signals.avgExecTime,
      R,
      localShare,
      localRatio,
      remoteRatio,
      signals.avgInputRate,
      signals.chainedMultiplier,
      totalLoad,
      targetN);

    return targetN;
}

bool Planner::evaluateReschedule(
  const faabric::planner::ApplicationMetrics::ScalingSignals& signals,
  int maxHostNum)
{
    /***
     Detect whether reschedule should be triggered.
     The conditions to trigger reschedule (Logical OR):
     1. Last reschedule exceeds the periodic reschedule interval.
     2. The input rate stably changes for some seconds.
     Only compute targetN and perform reschedule if a condition is met.
     ***/
    long nowMs = faabric::util::getGlobalClock().epochMillis();
    double currentRate = signals.avgInputRate;

    // If stableInputRate is not set, initialize it with the current rate.
    if (stableInputRate <= 0.0 && currentRate > 0.0)
        stableInputRate = currentRate;

    bool inputRateTriggered = false;
    if (stableInputRate > 0.0 && currentRate > 0.0) {
        double relChange =
          std::abs(currentRate - stableInputRate) / stableInputRate;

        if (relChange <= inputRateDeviationRatio) {
            // Rate returned to baseline — cancel any pending detection.
            inputRateChangeDetectedMs = 0;
        } else if (inputRateChangeDetectedMs == 0) {
            // First deviation observed — start the stability window.
            inputRateChangeDetectedMs = nowMs;
            pendingInputRate = currentRate;
            SPDLOG_DEBUG(
              "Input rate change detected: {:.1f} -> {:.1f} ({:.1f}%)",
              stableInputRate,
              currentRate,
              relChange * 100.0);
        } else {
            // Already tracking — check whether the new rate has stabilized.
            double pendingDev =
              pendingInputRate > 0.0
                ? std::abs(currentRate - pendingInputRate) / pendingInputRate
                : 1.0;
            bool stableEnough = pendingDev <= pendingDevToleranceRatio;
            bool windowElapsed =
              nowMs - inputRateChangeDetectedMs >= inputRateStabilityWindowMs;
            if (!stableEnough) {
                // Rate still drifting — restart the stability window.
                inputRateChangeDetectedMs = nowMs;
                pendingInputRate = currentRate;
            } else if (windowElapsed) {
                inputRateTriggered = true;
            }
        }
    }

    bool periodicTriggered =
      (nowMs - lastPeriodicRescheduleMs >= periodicRescheduleIntervalMs);

    if (!inputRateTriggered && !periodicTriggered)
        return false;

    if (scheduleMode == 0) {
        // Open-ended Binpack: do NOT predict the worker count. Hand the full
        // host set to the capacity-aware packer (groupNodesCapacity), which
        // opens workers on demand under the per-worker capacity budget and lets
        // the actual N fall out of the placement. rescheduleApp() then rebuilds
        // activeHosts/schedHostNum from the workers the packer actually used.
        lastPeriodicRescheduleMs = nowMs;
        stableInputRate = currentRate;
        inputRateChangeDetectedMs = 0;
        rescheduleApp(0, maxHostNum);
    } else if (scheduleMode == 3) {
        int targetN = state.applicationMetrics
                        ? state.applicationMetrics->computeAdaptiveHostCount(
                            signals.avgInputRate, maxHostNum)
                        : maxHostNum;
        lastPeriodicRescheduleMs = nowMs;
        // Natively, mode 3 only ever reacts to a change in the worker count, so
        // an unchanged N means an unchanged schedule. Under CLAST placement the
        // layout also depends on the input rate (the capacity packer re-places
        // at the current rate), so a stable N is no reason to skip.
        if (targetN <= 0 || (!isClastPlacement && targetN == schedHostNum))
            return false;

        rescheduleApp(0, maxHostNum);
        stableInputRate = currentRate;
        inputRateChangeDetectedMs = 0;
    } else if (scheduleMode == 4) {
        lastPeriodicRescheduleMs = nowMs;
        stableInputRate = currentRate;
        inputRateChangeDetectedMs = 0;
        rescheduleApp(0, isClastPlacement ? maxHostNum : 0);
    }

    return true;
}

int Planner::predictHostNum(double inputRate)
{
    faabric::util::SharedLock lock(plannerMx);
    if (!state.applicationMetrics) {
        return schedHostNum;
    }
    int maxHostNum = (int)state.hostMap.size();
    if (maxHostNum == 0) {
        return 0;
    }

    if (scheduleMode == 3) {
        return state.applicationMetrics->computeAdaptiveHostCount(inputRate,
                                                                  maxHostNum);
    }

    if (scheduleMode == 4) {
        // Non-linear model prediction: instance demand from the fitted r(p)
        // curves, folded to a host count. STRICTLY READ-ONLY — this only
        // computes and returns; schedHostNum / activeHosts are not touched.
        if (!stateAwareScheduler) {
            return schedHostNum;
        }
        auto signals = state.applicationMetrics->getScalingSignals(
          scalingDecisionPeriodMs / 1000);
        // Per-worker executor capacity: max_executors when configured (one
        // executor = one CPU), otherwise the average reported slots.
        double capPerHost = static_cast<double>(maxExecutorsPerWorker);
        if (capPerHost <= 0.0) {
            long totalSlots = 0;
            for (const auto& [ip, host] : state.hostMap) {
                totalSlots += std::max(1, static_cast<int>(host->slots()));
            }
            capPerHost = static_cast<double>(totalSlots) /
                         static_cast<double>(state.hostMap.size());
        }
        if (capPerHost <= 0.0) {
            return schedHostNum;
        }
        long totalInstances =
          stateAwareScheduler->predictNonlinearInstanceTotal(inputRate,
                                                             signals);
        if (totalInstances <= 0) {
            // No application / no input rate: no better answer than the
            // currently scheduled host count.
            SPDLOG_INFO("predictHostNum(mode 4): model cold, returning "
                        "current schedHostNum={}",
                        schedHostNum);
            return schedHostNum;
        }
        int hosts = static_cast<int>(
          std::ceil(static_cast<double>(totalInstances) / capPerHost));
        hosts = std::min(std::max(hosts, 1), maxHostNum);
        SPDLOG_INFO("predictHostNum(mode 4): rate={:.1f} -> {} instances "
                    "-> {} hosts (capPerHost={:.1f}, max={})",
                    inputRate,
                    totalInstances,
                    hosts,
                    capPerHost,
                    maxHostNum);
        return hosts;
    }

    // scheduleMode == 0 (default): model-based prediction
    auto signals = state.applicationMetrics->getScalingSignals(
      scalingDecisionPeriodMs / 1000);
    signals.avgInputRate = inputRate;

    if (stateAwareScheduler) {
        const auto& inputNodeNames = stateAwareScheduler->getInputNodeNames();
        if (!inputNodeNames.empty()) {
            auto workloads = state.applicationMetrics->getOptWorkloads();
            long inputCount = 0, totalCount = 0;
            for (const auto& [name, count] : workloads)
                totalCount += count;
            for (const auto& inputName : inputNodeNames)
                if (workloads.count(inputName))
                    inputCount += workloads.at(inputName);
            if (inputCount > 0)
                signals.chainedMultiplier =
                  static_cast<double>(totalCount - inputCount) / inputCount;
        }
    }

    return computeTargetHostNum(signals, schedHostNum, maxHostNum);
}

Planner& getPlanner()
{
    static Planner planner;
    return planner;
}
}
