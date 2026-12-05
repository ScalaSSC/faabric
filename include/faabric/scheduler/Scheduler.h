#pragma once

#include <faabric/batch-scheduler/DecentralizedScheduler.h>
#include <faabric/executor/Executor.h>
#include <faabric/planner/PlannerClient.h>
#include <faabric/proto/faabric.pb.h>
// #include <faabric/scheduler/InstancesLoadState.h>
#include <faabric/batch-scheduler/RuntimeSummary.h>
#include <faabric/scheduler/InstancesRuntimeStats.h>
#include <faabric/snapshot/SnapshotRegistry.h>
#include <faabric/transport/PointToPointBroker.h>
#include <faabric/util/PeriodicBackgroundThread.h>
#include <faabric/util/clock.h>
#include <faabric/util/queue.h>
#include <faabric/util/snapshot.h>

#include <deque>
#include <set>
#include <shared_mutex>

#define DEFAULT_THREAD_RESULT_TIMEOUT_MS 1000

namespace faabric::scheduler {

class Scheduler;

Scheduler& getScheduler();

/**
 * Background thread that periodically checks to see if any executors have
 * become stale (i.e. not handled any requests in a given timeout). If any are
 * found, they are removed.
 */
class SchedulerReaperThread : public faabric::util::PeriodicBackgroundThread
{
  public:
    void doWork() override;
};

class Scheduler
{
  public:
    Scheduler();

    ~Scheduler();

    // `movedOut`, if given: where units now live that the sender still sent
    // requests for here (see FluxRoom::moves).
    void enqueueMessageBatch(
      std::unique_ptr<faabric::MessageBatch> msgs,
      std::vector<faabric::ShardMove>* movedOut = nullptr);

    // `locallyTriggered`: the requests were set off by functions that ran
    // here and were routed back here (see FluxParidxLoad::arrivedExternal).
    void enqueueMessageBatch(
      std::list<std::unique_ptr<faabric::Message>> msgs,
      std::string invokeHost,
      bool locallyTriggered = false,
      std::vector<faabric::ShardMove>* movedOut = nullptr);

    void setMessageResults();

    // Check the waiting queue peroiodically.
    void batchTimerCheck();

    bool registerApp(std::unique_ptr<batch_scheduler::Application> app);

    void enqueueChainedCalls(
      std::vector<std::unique_ptr<faabric::Message>> msgs);

    // ModeFlux: chained requests a function running here just set off, per
    // "caller>callee" operator pair (fluxEdgeKey). Only the edges into a
    // stateless operator with several callers are counted; see
    // FluxDag::sharedChildOps.
    void recordChainedCallsFlux(const std::map<std::string, int64_t>& edges);

    void enqueueSetResults(std::shared_ptr<faabric::BatchExecuteRequest> req);

    // Dispatches batches from one queue for up to batchCheckPeriod. Returns
    // whether it stopped only because that time ran out, with requests still
    // waiting that could run now -- as opposed to running out of requests, or
    // of run slots or executors, which a later event will signal.
    bool executeBatchForQueue(const std::string& userFuncPar,
                              util::BatchQueueBase& waitingQueue);

    void resetParameter(std::string key, int32_t value);

    void reset();

    void resetThreadLocalCache();

    void shutdown();

    bool isShutdown() { return _isShutdown; }

    void broadcastSnapshotDelete(const faabric::Message& msg,
                                 const std::string& snapshotKey);

    int reapStaleExecutors();

    long getFunctionExecutorCount(const faabric::Message& msg);

    void flushState();

    // ----------------------------------
    // Message results
    // ----------------------------------

    /**
     * Caches a message along with the thread result, to allow the thread result
     * to refer to data held in that message (i.e. snapshot diffs). The message
     * will be destroyed once the thread result is consumed.
     */
    void setThreadResultLocally(uint32_t appId,
                                uint32_t msgId,
                                int32_t returnValue,
                                faabric::transport::Message& message);

    std::vector<std::pair<uint32_t, int32_t>> awaitThreadResults(
      std::shared_ptr<faabric::BatchExecuteRequest> req,
      int timeoutMs = DEFAULT_THREAD_RESULT_TIMEOUT_MS);

    size_t getCachedMessageCount();

    // std::string getThisHost();

    void addHostToGlobalSet();

    void addHostToGlobalSet(
      const std::string& host,
      std::shared_ptr<faabric::HostResources> overwriteResources = nullptr);

    void removeHostFromGlobalSet(const std::string& host);

    void setThisHostResources(faabric::HostResources& res);

    // ----------------------------------
    // Testing
    // ----------------------------------
    std::vector<faabric::Message> getRecordedMessages();

    void clearRecordedMessages();

    // ----------------------------------
    // Function Migration
    // ----------------------------------
    std::shared_ptr<faabric::PendingMigration> checkForMigrationOpportunities(
      faabric::Message& msg,
      int overwriteNewGroupId = 0);

    // ----------------------------------
    // Status Collection
    // ----------------------------------
    int getMonitoredInfoTest();

    void updateHosts(const std::vector<std::string>& hosts);

    // What one re-plan cost this worker. The pause runs from the moment
    // dispatching stops to the moment it resumes; state and messages count
    // everything packed, the sent ones only what left for another worker.
    struct StateUpdateCost
    {
        // Phase 1 of a re-plan: waiting out the batches already running.
        int64_t drainUs = 0;
        int64_t pauseUs = 0;
        int64_t packUs = 0;
        int64_t sendUs = 0;
        int64_t waitUs = 0;
        int64_t stateBytes = 0;
        int64_t sentStateBytes = 0;
        int queuedMessages = 0;
        int sentMessages = 0;
    };

    StateUpdateCost updateStatesInfo(
      const std::map<std::string, faabric::batch_scheduler::ScheduledOperator>&
        scheduledOperatorMap,
      const std::map<std::string, faabric::batch_scheduler::FunctionStateInfo>&
        statesInfo,
      int migrationVersion,
      bool isInitialization,
      std::map<std::string, std::set<std::string>>& transDestinationMap,
      std::map<std::string, std::set<std::string>>& transSourceMap,
      bool resumeAfter = true);

    // A re-plan in three rounds the planner runs over every worker in turn
    // (SyncStatesInfoRequest.phase): pauseForReplan, then updateStatesInfo
    // with resumeAfter false, then resumeAfterReplan. No worker resumes until
    // every worker has the new tables and state, so none can still route by
    // the old ones to a worker that has already moved on.
    StateUpdateCost pauseForReplan(int migrationVersion);
    StateUpdateCost resumeAfterReplan(int migrationVersion);

    void storeMigrateState(
      std::map<std::string, std::vector<uint8_t>>&& migrateState);

    void processMigrationData(const faabric::StateMigrationRequest& req);

    // void updateWorkersLoad();

    std::map<std::string, InstanceStatsResult> getRuntimeStats();

    void updateStatelessDist(
      const std::map<std::string, std::map<std::string, int>>&
        sourceCountStats);

    std::string getLocalPersistentState(std::string key);

    void setLocalPersistentState(
      const std::map<std::string, std::string>& kvMap);

    // std::queue<std::tuple<double, double>> getCpuRecordHistory();

    std::map<std::string, int> getMaxReplicasMap();

    std::map<std::string, InstanceMetricsResult> getWorkerMetrics(
      bool isRuntime = false);

    std::tuple<std::map<std::string, int>, double, double> getStatsSnapshot();

    // Per queue with requests waiting: the age (us) of the input its next
    // request descends from.
    std::map<std::string, int64_t> getQueueHeadAgesUs();

    // Hands the planner's previous-round stats of all workers to
    // decentralScheduler.
    void setClusterWorkerStats(
      std::map<std::string, faabric::WorkerStats>&& stats);

    /**
     * ModeFlux: take over what another worker is handing to us. Installs
     * every unit's state -- replacing a whole paridx, merging a shard's keys
     * into the local copy of its paridx -- marks the units known so
     * admitMessageFlux leaves them alone, and enqueues the requests that
     * travelled with them. Called synchronously by the sender before it flips
     * the owners in Redis.
     */
    void receiveShardFlux(faabric::FluxShardMigrationRequest& req);

    /**
     * ModeFlux: every unit of state this worker has handed off and not taken
     * back,
     * reported in each stats round so the planner, and through it every
     * other worker, learns the new owners.
     */
    std::vector<faabric::ShardMove> getFluxShardMoves();

    // ModeFlux: adds this worker's per-paridx load and capacity to the stats
    // it reports every round.
    void fillFluxWorkerStats(faabric::WorkerStats& out);

    // An executor reset itself after a batch, taking `wallUs` of wall time
    // and `cpuNs` of CPU time (any mode; see FluxOverheadStats).
    void recordExecutorReset(int64_t wallUs, int64_t cpuNs)
    {
        fluxOverhead.resets.fetch_add(1, std::memory_order_relaxed);
        fluxOverhead.resetUs.fetch_add(wallUs, std::memory_order_relaxed);
        fluxOverhead.resetCpuNs.fetch_add(cpuNs, std::memory_order_relaxed);
    }

    // The reset under way was done in place, not by re-instantiating the
    // module (light_reset): it copied `copiedBytes` back from the clean
    // image, zeroed `zeroedBytes` in place and dropped `droppedBytes`, and
    // `grew` says whether the memory had grown past its first size.
    void countLightReset(int64_t copiedBytes,
                         int64_t zeroedBytes,
                         int64_t droppedBytes,
                         bool grew)
    {
        fluxOverhead.lightResets.fetch_add(1, std::memory_order_relaxed);
        fluxOverhead.resetCopiedBytes.fetch_add(copiedBytes,
                                                std::memory_order_relaxed);
        fluxOverhead.resetZeroedBytes.fetch_add(zeroedBytes,
                                                std::memory_order_relaxed);
        fluxOverhead.resetDroppedBytes.fetch_add(droppedBytes,
                                                 std::memory_order_relaxed);
        if (grew) {
            fluxOverhead.grownResets.fetch_add(1, std::memory_order_relaxed);
        }
    }

    // An executor thread took `execFaults` minor page faults running a batch
    // and `resetFaults` in the reset after it (0 if it did not reset).
    void recordBatchFaults(int64_t execFaults, int64_t resetFaults)
    {
        fluxOverhead.execMinorFaults.fetch_add(execFaults,
                                               std::memory_order_relaxed);
        fluxOverhead.resetMinorFaults.fetch_add(resetFaults,
                                                std::memory_order_relaxed);
        fluxOverhead.faultBatches.fetch_add(1, std::memory_order_relaxed);
    }

    // ModeFlux: one stats round handled here took `cpuNs` of CPU time, and
    // the stats it reported were `bytes` long.
    void recordFluxStatsRound(int64_t cpuNs, int64_t bytes)
    {
        fluxOverhead.statsCpuNs.fetch_add(cpuNs, std::memory_order_relaxed);
        fluxOverhead.statsRounds.fetch_add(1, std::memory_order_relaxed);
        fluxOverhead.lastStatsBytes.store(bytes, std::memory_order_relaxed);
    }

    // ModeFlux: the planner's advice for this worker (see FluxOffloadPlan).
    void setFluxAdvice(
      faabric::batch_scheduler::StateAwareScheduler::FluxAdvice advice,
      double inputRateScale)
    {
        decentralScheduler.setFluxAdvice(std::move(advice), inputRateScale);
        fluxAdviceArrived.store(true, std::memory_order_release);
    }

    // ModeFlux: this worker's room now -- its capacity over a period less its
    // demand over its live queues -- and whether it was busy over its last
    // period. What it replies to the requests it is sent. Zero outside
    // ModeFlux and under Pheromone.
    faabric::FluxRoom fluxRoomNow();

    // ModeFlux: the planner's advice to hand every unit of an operator held
    // here to another worker (FluxOffloadPlan.mergeTo). Acted on, at most
    // once, by the next rebalancing round that finds this worker not short.
    void setFluxMergeAdvice(std::map<std::string, std::string> mergeTo)
    {
        std::lock_guard<std::mutex> lock(fluxMergeMx);
        fluxMergeAdvice = std::move(mergeTo);
    }

    // `msg` is the first message of the batch that finished.
    void notifyExecutorFinished(const faabric::Message& msg);

    // An executor done with its batch -- reset and with its thread free again
    // -- going back to its pool to be handed out anew. Called from the
    // executor's own thread.
    void returnExecutor(faabric::executor::Executor* executor);

    void notifyExecutorStart();

    double getAverageExecutors() const;

    double getLastVmCpu();

  private:
    std::string thisHost;

    faabric::util::SystemConfig& conf;

    std::shared_mutex mx;

    std::atomic<bool> _isShutdown = false;

    int scheduleMode = 0;

    // Maximum number of replicas per function
    // int maxReplicas = 8;
    std::map<std::string, int> maxReplicasMap;

    // Maximum number of concurrent executors in the worker
    int maxExecutors = 10;

    int executeBatchsize;

    // ---- Executors ----
    // One pool of warm executors per executorPoolKey, each with its own lock,
    // so handing out and taking back executors neither scans a pool nor
    // contends with anything outside it.
    struct ExecutorPool
    {
        std::mutex mx;
        // Every executor of the pool, by address, owning it.
        std::unordered_map<faabric::executor::Executor*,
                           std::shared_ptr<faabric::executor::Executor>>
          all;
        // The idle ones, the most recently returned last: it is the one
        // handed out next, its caches the warmest.
        std::vector<faabric::executor::Executor*> idle;
    };
    // Only written when a pool is added or all are dropped.
    std::shared_mutex executorPoolsMx;
    std::unordered_map<std::string, std::shared_ptr<ExecutorPool>>
      executorPools;

    // The pool for `key`, created if missing and `create` is set.
    std::shared_ptr<ExecutorPool> getExecutorPool(const std::string& key,
                                                  bool create);

    std::atomic<int> runningExecutors{ 0 };
    std::atomic<int64_t> currentWindowSec{ 0 };
    std::atomic<long long> currentSecondSum{ 0 };
    std::atomic<long long> currentSecondCount{ 0 };
    std::atomic<double> lastSecondAverage{ 0.0 };

    faabric::util::ThreadSafeQueue<std::string> readyDispatchQueue;
    std::vector<std::thread> dispatchThreads;
    void dispatchWorkerLoop();

    // ---- Event-driven dispatch ----
    // Dispatchers sleep until a queue has something that could run: requests
    // arrived, a batch finished and freed its run slot, or requests came back
    // to a queue. The event marks the queue pending and wakes a dispatcher,
    // so requests start as soon as they can instead of at the next tick.
    //
    // Queues with something to dispatch (queue key -> when marked), and the
    // ones a dispatcher is working on: each queue is worked on by one
    // dispatcher at a time.
    std::mutex dispatchMx;
    std::condition_variable dispatchCv;
    std::map<std::string, int64_t> dispatchPending;
    std::set<std::string> dispatchActive;
    // Guarded by dispatchMx.
    bool stopDispatcher = false;

    void markDispatchPending(const std::string& userFuncPar);

    // Marks every non-empty queue. After a pause in dispatching (a central
    // state update), and as a safety net against a missed event.
    void markAllDispatchPending();

    // Picks the pending queue to work on next and marks it active: the one
    // whose next request descends from the oldest input under ModeFlux, the
    // one pending longest otherwise. Caller holds dispatchMx.
    std::string pickDispatchQueue();

    // Wakes the chained-call dispatcher and the result reporter.
    faabric::util::WakeSignal chainedWake;
    faabric::util::WakeSignal resultsWake;

    // ---- Threads ----
    faabric::snapshot::SnapshotRegistry& reg;

    std::unordered_map<uint32_t, faabric::transport::Message>
      threadResultMessages;

    // ---- Planner----
    faabric::planner::KeepAliveThread keepAliveThread;

    // ---- Actual scheduling ----
    SchedulerReaperThread reaperThread;

    bool executorAvailable(const std::string& funcStr);

    // Which pool of warm executors serves `msg`. ModeFlux keeps one pool per
    // operator, shared by all its paridx: nothing in an executor is bound to
    // a paridx -- state is reached through the paridx of the message being
    // executed. Every other mode keeps one pool per paridx.
    std::string executorPoolKey(const faabric::Message& msg) const;

    // ModeFlux, per paridx: its run slots in use (the maxExecutors cap itself
    // is per operator, see fluxOperatorRunning), and what the paridx actually
    // achieves here, measured over rebalancing
    // windows. Measured rather than modelled on purpose: it takes in the
    // dispatch cadence, executor preparation and CPU contention, none of
    // which the execution time alone shows.
    struct FluxParidxLoad
    {
        // Batches running right now. The executor pool is shared by the
        // operator, so the cap is counted here rather than by pool size.
        int running = 0;
        // The current window: when it started, when `running` last changed,
        // running batches integrated over time so far, requests finished.
        int64_t windowStartUs = 0;
        int64_t lastChangeUs = 0;
        double runningIntegralUs = 0;
        int64_t finished = 0;
        // Requests queued here in the current window, and of those, the ones
        // that came from elsewhere rather than from functions that ran here.
        // For a stateless operator some other calls, only the latter are new
        // work: the rest is in its callers' chain work.
        int64_t arrived = 0;
        int64_t arrivedExternal = 0;
        // The last complete window: requests finished per second, and the
        // executor time one request took (average running batches over that
        // rate). The latter keeps its last measured value through idle
        // windows.
        double ratePerSec = 0;
        double slotTimeUs = 0;
        // ...and requests queued per second, all and from elsewhere.
        double arrivalRatePerSec = 0;
        double externalArrivalRatePerSec = 0;
    };
    // Keyed by user/func/parIdx.
    std::mutex fluxParidxRunMx;
    std::map<std::string, FluxParidxLoad> fluxParidxLoad;
    // Batches running per operator (user/func), over all its paridx here,
    // guarded by fluxParidxRunMx. maxExecutors caps this: an operator gets the
    // same ceiling on a worker whether it is stateless, partitioned (one
    // paridx, every shard in it) or stateful with several state instances
    // (one paridx each) held here.
    std::map<std::string, int> fluxOperatorRunning;
    // Batches running over every paridx, guarded by fluxParidxRunMx.
    // Pheromone caps it at maxExecutors: a fixed set of executors per worker.
    // ModeFlux caps it at fluxWorkerExecutors when that is set.
    int fluxRunningTotal = 0;
    // A queue gave up on a cap that batches of other queues hold -- the
    // worker's, or its operator's when other paridx of it run here: the next
    // batch to end must wake every queue, not only its own. Guarded by
    // fluxParidxRunMx.
    bool fluxSharedCapWaiting = false;

    // Accounts the time since `running` last changed, and opens the first
    // window of a paridx seen for the first time.
    static void advanceFluxLoad(FluxParidxLoad& load, int64_t nowUs);

    // ModeFlux: requests queued per unit of state (see fluxUnitKey), over the
    // same windows as fluxParidxLoad and under the same lock. How much load a
    // unit would take with it if it moved.
    struct FluxUnitRate
    {
        int64_t arrived = 0;
        double ratePerSec = 0;
    };
    std::map<std::string, FluxUnitRate> fluxUnitRates;
    int64_t fluxUnitWindowStartUs = 0;

    // ModeFlux: chained requests set off here per edge (see
    // recordChainedCallsFlux), over the same windows as fluxParidxLoad: the
    // current window's count, and the last complete window's rate.
    std::mutex fluxEdgeMx;
    std::map<std::string, int64_t> fluxEdgeSetOff;
    std::map<std::string, double> fluxEdgeRatePerSec;
    int64_t fluxEdgeWindowStartUs = 0;

    // Counts requests just queued here: per paridx (user/func/par), and per
    // unit of state for those addressing one. Applied in one go per batch.
    // `external`: the requests came from elsewhere -- the planner, another
    // worker, a migration -- rather than from functions that ran here.
    void countFluxArrivals(const std::map<std::string, int>& perParidx,
                           const std::map<std::string, int>& perUnit,
                           bool external);

    // Work arriving here and work processed here over the last window, in
    // executor time (us) per second: requests per second times the executor
    // time one takes, summed over the paridx.
    static std::pair<double, double> fluxWorkRates(
      const std::map<std::string, FluxParidxLoad>& loads);

    // Takes a run slot for a batch of the paridx about to be dispatched, or
    // returns false if all are in use -- its operator's (maxExecutors, over
    // all the operator's paridx here) or the worker's (fluxWorkerExecutors).
    // Handed back by releaseParidxRunFlux if no batch ends up dispatched, or
    // by finishParidxRunFlux when the batch finishes; both return whether a
    // queue was left waiting for a cap that other queues hold, and so every
    // queue should be woken.
    bool reserveParidxRunFlux(const std::string& funcParStr);

    bool releaseParidxRunFlux(const std::string& funcParStr);

    bool finishParidxRunFlux(const std::string& funcParStr, int requests);

    // Hands one of the operator's run slots back. Caller holds
    // fluxParidxRunMx.
    void releaseOperatorRunFlux(const std::string& funcParStr);

    // Closes the current measurement window of every paridx and opens the
    // next. Once per rebalancing period.
    void rollFluxParidxWindows();

    std::map<std::string, FluxParidxLoad> snapshotFluxParidxLoads();

    // What the StateAwareScheduler reads about one of this worker's queues
    // when routing chained requests (keyed like the queue: user_func_par).
    faabric::batch_scheduler::StateAwareScheduler::FluxLocalLoad
    fluxLocalLoadOf(const std::string& userFuncPar);

    // What the StateAwareScheduler reads about this worker as a whole: the
    // executor time queued here and expected to arrive over `horizonUs`,
    // against its executor slots over it. Routing chained requests reads it
    // over the admission window, the room it replies with over a
    // rebalancing period.
    faabric::batch_scheduler::StateAwareScheduler::FluxLocalWork
    fluxLocalWorkOf(double horizonUs);

    // ModeFlux: this worker's work, in executor time, each request with the
    // stateless requests it will set off here: what is queued, and per
    // second what arrived from outside over the last window -- arrivals of
    // an operator's local children left out, their caller's share covering
    // them -- and, of that, what can only run here, the stateful. And of
    // what is queued, the part queued for stateless operators: what can move
    // without state.
    struct FluxWorkerWork
    {
        double queuedUs = 0;
        double statelessQueuedUs = 0;
        double arrivalUsPerSec = 0;
        double pinnedUsPerSec = 0;
    };
    FluxWorkerWork fluxWorkerWorkOf();

    // Time (us) handing work over to another worker has taken, averaged over
    // recent migrations: from freezing the units to flipping their owners.
    // What a moved request loses before it can start on the other side.
    // Written by the rebalancing thread, read by the stats report.
    std::atomic<double> fluxMigrationCostUs{ 0 };

    // Cumulative counters behind WorkerStats.fluxMigration, since the last
    // flush. See FluxMigrationStats.
    struct FluxMigrationCounters
    {
        std::atomic<int64_t> handovers{ 0 };
        std::atomic<int64_t> failed{ 0 };
        std::atomic<int64_t> outUnits{ 0 };
        std::atomic<int64_t> outStateReqs{ 0 };
        std::atomic<int64_t> outStateless{ 0 };
        std::atomic<int64_t> outStateBytes{ 0 };
        std::atomic<int64_t> migrateUs{ 0 };
        std::atomic<int64_t> inUnits{ 0 };
        std::atomic<int64_t> inStateReqs{ 0 };
        std::atomic<int64_t> inStateless{ 0 };
        std::atomic<int64_t> inStateBytes{ 0 };
        std::atomic<int64_t> fwdTombstone{ 0 };
        std::atomic<int64_t> fwdOwner{ 0 };
        std::atomic<int64_t> rerouted{ 0 };
        std::atomic<int64_t> splitUnits{ 0 };
        std::atomic<int64_t> mergeUnits{ 0 };
        std::atomic<int64_t> remigrations{ 0 };
        std::atomic<int64_t> spilled{ 0 };

        void reset()
        {
            for (auto* counter : { &handovers,
                                   &failed,
                                   &outUnits,
                                   &outStateReqs,
                                   &outStateless,
                                   &outStateBytes,
                                   &migrateUs,
                                   &inUnits,
                                   &inStateReqs,
                                   &inStateless,
                                   &inStateBytes,
                                   &fwdTombstone,
                                   &fwdOwner,
                                   &rerouted,
                                   &splitUnits,
                                   &mergeUnits,
                                   &remigrations,
                                   &spilled }) {
                counter->store(0, std::memory_order_relaxed);
            }
        }
    };
    FluxMigrationCounters fluxCounters;

    // ModeFlux: what scheduling, rebalancing and stats cost here, as
    // reported in FluxOverheadStats. Reset by flushes.
    struct FluxOverheadCounters
    {
        std::atomic<int64_t> routingCpuNs{ 0 };
        std::atomic<int64_t> routingWallNs{ 0 };
        std::atomic<int64_t> routedRequests{ 0 };
        std::atomic<int64_t> rebalanceCpuNs{ 0 };
        std::atomic<int64_t> rebalanceRounds{ 0 };
        std::atomic<int64_t> statsCpuNs{ 0 };
        std::atomic<int64_t> statsRounds{ 0 };
        std::atomic<int64_t> lastStatsBytes{ 0 };
        std::atomic<int64_t> handovers{ 0 };
        std::atomic<int64_t> prepareUs{ 0 };
        std::atomic<int64_t> waitUs{ 0 };
        std::atomic<int64_t> packUs{ 0 };
        std::atomic<int64_t> sendUs{ 0 };
        std::atomic<int64_t> flipUs{ 0 };
        std::atomic<int64_t> forwardUs{ 0 };
        std::atomic<int64_t> parkedRequests{ 0 };
        // The way from a queue to an executor (all modes): resets after a
        // batch, dispatching, and queues waiting for a dispatcher.
        std::atomic<int64_t> resets{ 0 };
        std::atomic<int64_t> resetUs{ 0 };
        std::atomic<int64_t> resetCpuNs{ 0 };
        std::atomic<int64_t> dispatchBusyUs{ 0 };
        std::atomic<int64_t> dispatchedBatches{ 0 };
        std::atomic<int64_t> pendingWaitUs{ 0 };
        std::atomic<int64_t> pendingPicks{ 0 };
        std::atomic<int64_t> lightResets{ 0 };
        std::atomic<int64_t> resetCopiedBytes{ 0 };
        std::atomic<int64_t> resetZeroedBytes{ 0 };
        std::atomic<int64_t> resetDroppedBytes{ 0 };
        std::atomic<int64_t> grownResets{ 0 };
        std::atomic<int64_t> execMinorFaults{ 0 };
        std::atomic<int64_t> resetMinorFaults{ 0 };
        std::atomic<int64_t> faultBatches{ 0 };
        // Chained requests sent on to other workers (any mode).
        std::atomic<int64_t> chainedSends{ 0 };
        std::atomic<int64_t> chainedSentRequests{ 0 };

        void reset()
        {
            for (auto* counter : { &routingCpuNs,     &routedRequests,
                                   &rebalanceCpuNs,   &rebalanceRounds,
                                   &statsCpuNs,       &statsRounds,
                                   &lastStatsBytes,   &handovers,
                                   &prepareUs,        &waitUs,
                                   &packUs,           &sendUs,
                                   &flipUs,           &forwardUs,
                                   &parkedRequests,   &resets,
                                   &resetUs,          &resetCpuNs,
                                   &dispatchBusyUs,   &dispatchedBatches,
                                   &pendingWaitUs,    &pendingPicks,
                                   &lightResets,      &resetCopiedBytes,
                                   &resetZeroedBytes, &resetDroppedBytes,
                                   &grownResets,      &execMinorFaults,
                                   &resetMinorFaults, &faultBatches,
                                   &routingWallNs }) {
                counter->store(0, std::memory_order_relaxed);
            }
            chainedSends.store(0, std::memory_order_relaxed);
            chainedSentRequests.store(0, std::memory_order_relaxed);
        }
    };
    FluxOverheadCounters fluxOverhead;

    // Marks `msg` as having gone on to another worker once more.
    static void countForward(faabric::Message& msg)
    {
        msg.set_forwardcount(msg.forwardcount() + 1);
    }


    std::shared_ptr<faabric::executor::Executor> claimExecutor(
      faabric::Message& msg
      // ,faabric::util::FullLock& schedulerLock
    );

    // ---- Accounting and debugging ----
    std::vector<faabric::Message> recordedMessages;

    // ---- Point-to-point ----
    faabric::transport::PointToPointBroker& broker;

    // A queue stores the uninvoked requests: MAP<UserFuncPar, Queue>
    std::shared_mutex waitingQueuesMx;
    std::map<std::string, std::unique_ptr<faabric::util::BatchQueue>>
      waitingQueues;

    std::shared_mutex chainedCallMsgsMx;
    std::vector<std::unique_ptr<faabric::Message>> chainedCallMsgs;

    std::shared_mutex setResultMsgsMx;
    std::vector<std::unique_ptr<faabric::Message>> setResultMsgs;
    // When the oldest result in setResultMsgs came in (under its lock).
    int64_t setResultFirstAtUs = 0;

    // Results go to the planner in batches (any mode): a batch leaves once
    // it holds resultBatchMax results, or resultBatchLingerUs after its
    // first one came in. The planner takes in every worker's results one
    // message at a time per worker, so fewer, fuller messages are what let
    // more results through. 0 linger sends whatever is there at once.
    std::atomic<int> resultBatchLingerUs{ 10000 };
    std::atomic<int> resultBatchMax{ 1024 };
    // Results of a registered application's operators leave behind what the
    // planner never reads of them: their input, output and metric map.
    std::atomic<bool> resultSlim{ true };

    // Chained requests for other workers (any mode), like results: with a
    // linger they are held until chainedBatchLingerUs after the oldest, or
    // until one worker has chainedBatchMax of them. Requests kept here never
    // wait. 0 (default): they go as soon as they are routed.
    std::atomic<int> chainedBatchLingerUs{ 0 };
    std::atomic<int> chainedBatchMax{ 1024 };

    // ---- Batch Execution ----
    std::thread batchTimerThread;
    bool stopBatchTimer = false;

    std::thread setResultThread;
    int plannerCallInterval = 20; // ms

    int batchInterval = 20; // ms

    // ----- Scheduling Info -----
    int dispatchPeriod = 20;  // ms
    int batchCheckPeriod = 5; // ms

    // stateUpdateMx is used to prevent central scheduler update state when
    // the executor is running.
    std::shared_mutex stateUpdateMx;

    // A re-plan (updateStatesInfo) swaps what is read without stopping for
    // it: the routing tables, by the chained-call router and dispatchers,
    // and the replica budgets, by the dispatchers.
    std::shared_mutex routeSwapMx;
    std::shared_mutex maxReplicasMx;

    // scheduledMsgsMapMx is used for scheduledMsgsMap which are the chained
    // call messages to be dispatched.
    std::shared_mutex scheduledMsgsMapMx;
    std::map<std::string, std::list<std::unique_ptr<Message>>> scheduledMsgsMap;

    // The migrated messages received from other hosts.
    util::ThreadSafeQueue<std::unique_ptr<faabric::MessageBatch>> migratedMsgs;

    // The migrated state received from other hosts.
    std::shared_mutex migratedStateMapMx;
    std::multimap<std::string, std::vector<uint8_t>> migratedStateMap;

    faabric::batch_scheduler::DecentralizedScheduler decentralScheduler;

    std::map<std::string, std::string> registeredHostsMap;

    faabric::batch_scheduler::HostMap hostMap;

    faabric::batch_scheduler::HostMap activeHosts;

    // ---- ModeFlux units of state ----
    // Ownership, locking and migration all work on units of state (see
    // StateAwareScheduler::fluxUnitKey): the whole paridx of a stateful
    // operator, or one shard of a partitioned operator's single paridx. Every
    // map below is keyed by unit key.

    // Units this worker has admitted requests for -- owned per Redis, or not
    // needing state at all -- plus the paridx whose FunctionState exists here.
    // Keeps admitMessageFlux to one set lookup per message once an operator is
    // running.
    std::shared_mutex fluxKnownUnitsMx;
    std::set<std::string> fluxKnownUnits;

    // Throttle for logFluxExecutorCensus.
    std::atomic<int64_t> lastFluxExecutorLogMs{ 0 };
    // Throttle for claimExecutor's warning of a pool past its budget.
    std::atomic<int64_t> lastPoolOverBudgetLogMs{ 0 };

    // ---- ModeFlux rebalancing ----
    // Guards the four maps below. Never held across a network call. Shared
    // for the enqueue and dispatch paths, which only look.
    std::shared_mutex fluxMigrationMx;
    // Units being handed off right now. Requests for them are parked in
    // fluxPendingMsgs rather than queued, and nothing dispatches them.
    std::set<std::string> fluxMigratingUnits;
    std::map<std::string, std::vector<std::unique_ptr<faabric::Message>>>
      fluxPendingMsgs;
    // Units this worker handed off. A request that still reaches us for one
    // was routed on a stale owner and is forwarded. Dropped if the unit ever
    // comes back.
    std::map<std::string, faabric::ShardMove> fluxMovedUnits;
    // When each unit last left this worker (us), to count one that comes
    // back soon after as a ping-pong.
    std::unordered_map<std::string, int64_t> fluxMovedOutAtUs;
    // The rebalancing round each unit in fluxMovedUnits left in: a sender
    // stale on one is stale on every unit that left with it.
    std::unordered_map<std::string, uint64_t> fluxMovedRound;
    // Counts rebalancing rounds, for fluxMovedRound.
    std::atomic<uint64_t> fluxRebalanceRound{ 0 };
    // Size of fluxMigratingUnits + fluxMovedUnits, read lock-free by the
    // enqueue and dispatch paths to skip the mutex until the first migration.
    std::atomic<int> fluxRouteRecords{ 0 };

    // One lock per unit. A dispatched batch holds the lock of every unit its
    // requests address, shared, until the batch has finished executing; a
    // migration holds it exclusively, which is how it waits out every running
    // access to the unit -- including one that has read and locked the state
    // and has yet to write it back. Batches of other shards of the same
    // paridx are not held up.
    std::shared_mutex fluxUnitLocksMx;
    std::map<std::string, std::shared_ptr<std::shared_mutex>> fluxUnitLocks;
    std::shared_ptr<std::shared_mutex> getFluxUnitLock(
      const std::string& unitKey);

    std::thread fluxRebalanceThread;
    // ms between rebalancing rounds; 0 disables rebalancing. Also the horizon
    // a round plans for: what a paridx will not get through here before the
    // next round is what is worth moving.
    int fluxRebalancePeriod = 1000;
    // ModeFlux: set when the planner's advice arrives with its stats round.
    // A round then rebalances at once (see fluxRebalanceLoop).
    std::atomic<bool> fluxAdviceArrived{ false };
    // Most requests one worker hands off per round, over all targets,
    // stateless and stateful alike. A unit goes whole or not at all, so one
    // whose backlog exceeds what is left is skipped -- unless it is the first
    // unit of the round, which may go over, or a unit bigger than the budget
    // could never move.
    int fluxMigrateRequests = 10000;
    // Executors a worker can run at once. Flux caps executors per operator,
    // not per worker; this is what bounds a worker as a whole.
    int fluxWorkerSlots = 0;
    // ModeFlux: the most batches this worker runs at once, over all its
    // queues -- a hard cap on top of maxExecutors per operator, and the most
    // slots its capacity can be taken to have. 0 (default): no cap.
    std::atomic<int> fluxWorkerExecutors{ 0 };

    // ModeFlux: the executors held and cores kept busy here, for the logs.
    // Every window closed by rollFluxParidxWindows adds one sample -- its
    // length, the executor time held over it, the CPU time this process
    // took -- and the last kFluxCapacityWindowSec of them give the averages.
    // Samples under fluxParidxRunMx; the results are read without it. Reset
    // by flushes. The capacity itself comes from busy periods (rollFluxCapacity).
    struct FluxCapacitySample
    {
        int64_t spanUs = 0;
        double occupiedUs = 0;
        double cpuUs = 0;
    };
    std::deque<FluxCapacitySample> fluxCapacitySamples;
    int64_t fluxCapacityLastRollUs = 0;
    int64_t fluxCapacityLastCpuNs = -1;
    std::atomic<double> fluxOccupiedExecutors{ 0 };
    std::atomic<double> fluxBusyCores{ 0 };
    // 0 until measured.
    std::atomic<double> fluxCapacitySlots{ 0 };

    // Caller holds fluxParidxRunMx. `queued`: whether requests wait here
    // now.
    void rollFluxCapacity(int64_t nowUs,
                          int64_t cpuNs,
                          double occupiedUs,
                          bool queued);

    // ModeFlux: how many executors this worker can keep running. A worker
    // is busy over a period when the requests it started then waited for a
    // run slot fluxBusyWaitMs or more on average -- or none started while
    // some waited -- and saturated when it is busy and also held
    // fluxSaturatedOccupancyPct of its executor cap over the period. Busy
    // goes into the room it reports and its merges; saturated alone
    // measures. Saturated, it runs as many executors as it can, so the
    // batches it ran on average over its saturated periods are what it can
    // carry: the capacity is that average over the last
    // fluxCapacityBusyPeriods of them, kept when it is not saturated -- an
    // idle worker shows nothing new -- until it has not been saturated for
    // fluxCapacityRecoverPeriods periods in a row: then it moves towards the
    // cap. Until the first, nothing says it cannot run its executor cap
    // (fluxExecutorCap).
    // CPU is not consulted: locks and state keep cores idle however many
    // executors run. Reset by flushes.
    //
    // Queue waits of the requests started since the last period closed.
    std::atomic<int64_t> fluxQueueWaitSumUs{ 0 };
    std::atomic<int64_t> fluxQueueWaitCount{ 0 };
    // flux_admit_wait_ms (alias flux_busy_wait_ms): the admission window,
    // here the mean wait from which a worker is busy.
    std::atomic<int> fluxBusyWaitMs{ 20 };
    // flux_saturated_occupancy_pct.
    std::atomic<int> fluxSaturatedOccupancyPct{ 70 };
    // flux_capacity_busy_periods, and the last that many saturated periods:
    // their length and the executor time held over each (us). Under
    // fluxParidxRunMx.
    std::atomic<int> fluxCapacityBusyPeriods{ 5 };
    std::deque<std::pair<int64_t, double>> fluxBusyPeriods;
    // The last period closed: whether busy, and its mean queue wait (us).
    std::atomic<bool> fluxBusyLastPeriod{ false };
    std::atomic<double> fluxQueueWaitLastUs{ 0 };
    // The capacity last observed so (slots); 0 until the first saturated
    // period.
    std::atomic<double> fluxObservedCapacitySlots{ 0 };
    // flux_capacity_recover_periods: after that many periods in a row not
    // saturated, and after each further one, the reading moves halfway to
    // the cap, until a saturated period measures it again. 0 = never.
    // Without it a low reading stays for good: no worker is sent more than
    // it says it carries, so it is never saturated again.
    std::atomic<int> fluxCapacityRecoverPeriods{ 3 };
    // Periods in a row not saturated. Under fluxParidxRunMx.
    int fluxCalmPeriods = 0;

    // The most executors this worker runs at once: its cap if it has one,
    // else what one operator may run (maxExecutors; K = M).
    double fluxExecutorCap() const;

    // The slots to plan with here: as measured, or the executor cap before
    // they are; fluxWorkerSlots outside ModeFlux and under Pheromone.
    double fluxCapacitySlotsNow() const;
    bool fluxDynamicCapacityOn() const;

    void fluxRebalanceLoop();

    // Pheromone: requests that found no idle executor here and are still
    // waiting this long (ms) after go to the planner, the coordinator.
    std::atomic<int> pheromoneForwardDelayMs = 5;
    // Whether choosing Pheromone turned access_state_remote on, so that
    // choosing another mode, or Pheromone with Flux's state, turns it off
    // again.
    bool pheromoneSetRemoteState = false;
    // access_state_remote on under plain Pheromone, off again after.
    void applyPheromoneStateAccess();
    std::thread pheromoneForwardThread;
    void pheromoneForwardLoop();
    // Hands every request here that has waited too long to the planner.
    void forwardDeferredPheromone();

    // See setFluxMergeAdvice.
    std::mutex fluxMergeMx;
    std::map<std::string, std::string> fluxMergeAdvice;

    /**
     * ModeFlux: one rebalancing round: units of state, to the workers the
     * planner advised to cover this worker's state excess (FluxOffloadPlan),
     * one hand-over per target. Stateless requests are not rebalanced: those
     * queued past the admission window are sent on as routing sends them,
     * every admission window (spillStatelessFlux).
     *
     * The worker sheds its state excess X = Q_s + sigma lambda_pinned H - C~
     * over its live queues, in executor time with what each request sets off
     * here: Q_s what is queued for its units, lambda_pinned the stateful
     * arrivals, which can only run here; busy, X >= Q_s. It moves min(X, what
     * the planner gave its cover targets): what X has grown by since the
     * planner's view waits for a later round.
     *
     * What: units of state -- a unit takes with it its backlog and its
     * arrivals from now on, (B + l H) s^ over the next round -- fewest state
     * bytes per unit of that first -- small state, much work -- until X is
     * covered. Where: most work first, each to one of the targets claimed to
     * cover this worker's excess, up to what the planner gave it -- never to
     * its spares or the rest, which are for stateless requests --
     * (StateAwareScheduler::pickAdvisedTargetFlux, with `cover`), by most of
     * the operator there (what this round ships included), warm executors for
     * it, most left; only where afterwards neither side is as loaded, demand
     * over capacity, as this worker is now. What fits on none stays. An
     * operator's units thus fill one target before they spill onto the
     * next. Once the round is done, what was given to cover targets
     * and not moved is released for routing.
     *
     * Merges the planner advised go only in a calm round: no excess, and not
     * busy over the last period.
     */
    void rebalanceFlux();

    /**
     * ModeFlux: send on the stateless requests queued here past what would
     * start within the admission window, youngest first, each as routing
     * would send it afresh: to a spare, then one of the rest, that would
     * start it within the window and get through it this round -- by the
     * placement rule -- or, if none would, to the one that would start it
     * soonest, with room for it over the round, if sooner than here; else
     * it stays. A request moved once (forwardCount > 0: for a stateless
     * request only hand-overs count) is moved no more: it was sent where it
     * would start soonest, and moving it again only adds a hand-over, where
     * the next youngest has not been moved yet. Run every admission window
     * on the rebalancing thread: a target takes the backlog as fast as it
     * frees room, not all at once.
     */
    void spillStatelessFlux();
    // Rebalancing thread only (reset() stops it first): how many queued
    // stateless requests went on since the round began.
    int64_t fluxSpillRequests = 0;

    /**
     * ModeFlux: hand `units` (unit keys, each with the requests waiting for
     * it) and up to the given count of requests from each stateless queue in
     * `stateless` to `target`, in one request.
     *
     * Blocks new dispatches of every unit, waits for running ones to finish,
     * ships the lot, flips all owners in Redis at once, then forwards
     * whatever arrived meanwhile. All or nothing: if the hand-over fails,
     * every unit stays and every request goes back where it was.
     */
    struct FluxHandover
    {
        int units = 0;
        int statelessRequests = 0;
        size_t stateBytes = 0;
        // Requests queued for the units, which went with them.
        int queuedRequests = 0;
        // Size of the hand-over message: state, queued and stateless
        // requests. Parked requests follow in a batch of their own.
        size_t sentBytes = 0;
        // Wall time (us) of each phase; see FluxOverheadStats.
        int64_t prepareUs = 0;
        int64_t waitUs = 0;
        int64_t packUs = 0;
        int64_t sendUs = 0;
        int64_t flipUs = 0;
        int64_t forwardUs = 0;
        // Requests parked while the units were frozen.
        int64_t parked = 0;
        // The target's reply: its room once it had taken them in.
        bool hasRoom = false;
        faabric::FluxRoom room;
    };
    FluxHandover migrateToWorkerFlux(
      const std::string& target,
      const std::vector<std::string>& units,
      const std::vector<std::pair<std::string, int>>& stateless);

    /**
     * ModeFlux enqueue hook. Parks a request for a unit being migrated, or
     * collects one for a unit we handed off into `forwards` (by new owner),
     * noting in `forwardedRounds`, if given, the round the unit left in.
     * Returns true if the request was taken; false to queue it here.
     */
    bool divertMessageFlux(
      std::unique_ptr<faabric::Message>& msg,
      const std::string& unitKey,
      std::map<std::string, std::list<std::unique_ptr<faabric::Message>>>&
        forwards,
      std::set<uint64_t>* forwardedRounds = nullptr);

    /**
     * ModeFlux dispatch hook. Takes the lock of unit `unitKey` for a batch
     * about to run, adding it to `locks` unless the batch already holds it.
     * Fails, and takes nothing, if the unit is being migrated or was handed
     * off: the caller must then not run the request (see
     * returnUndispatchableFlux).
     */
    bool lockUnitForDispatchFlux(
      const std::string& unitKey,
      std::map<std::string, std::unique_ptr<faabric::util::SharedLock>>& locks);

    /**
     * ModeFlux dispatch hook. A request pulled from a queue that must not run
     * here after all: parked if its unit is mid-migration, forwarded if the
     * unit was handed off, otherwise put back in its queue.
     */
    void returnUndispatchableFlux(std::unique_ptr<faabric::Message> msg,
                                  const std::string& unitKey);

    void clearFluxMigrationState();

    /**
     * The hosts this worker may route to. ModeFlux pins no operator to a
     * worker and claims a unit's owner on demand, so every registered host
     * is a candidate -- and nothing ever narrows activeHosts under ModeFlux
     * anyway, since the planner sends no state-info broadcast. The other
     * modes deliberately route only to the workers the planner placed the
     * application on.
     */
    const faabric::batch_scheduler::HostMap& routableHosts() const
    {
        return scheduleMode == faabric::batch_scheduler::ModeFlux ? hostMap
                                                                  : activeHosts;
    }

    bool stopThreadTimer = false;

    std::thread dispatchChainedMsgsThread;

    std::atomic<bool> isUpdateState{ false };
    // When this worker stopped for the current re-plan (pauseForReplan; 0
    // when not paused by one), so its pause can be told whole at the end.
    std::atomic<int64_t> replanPauseStartUs{ 0 };

    InstancesRuntimeStats runtimeStats;

    void enqueueSchedMsgs(std::vector<std::string> hosts,
                          std::vector<std::unique_ptr<faabric::Message>> msgs);

    void dispatchChainedMsgs();

    bool parallelDispatch = true;
    std::shared_mutex reconfigMx;

    // All related to cpu record for each executor.
    // std::shared_mutex cpuRecordMx;
    // std::atomic<std::int64_t> cpuScheduleTime{ 0 };
    // std::chrono::steady_clock::time_point cpuRecordStart{};
    // std::chrono::seconds cpuRecordWindow{ 10 };
    // size_t historyCap = 60;
    // std::queue<std::tuple<double, double>> cpuRecordHistory;
    // std::map<std::string, clockid_t> runningThreads;
    // std::set<clockid_t> runningThreads;
    // std::map<clockid_t, int64_t> threadClockStartMap;

    std::mutex migrationMx;
    int currentMigrationVersion = 0;
    // MAP<migration version, set of updated states>
    std::map<int, std::set<std::string>> receivedMigrationSources;
    std::condition_variable migrationCv;

    using StateMigrationMap =
      std::map<std::string, std::map<std::string, std::vector<uint8_t>>>;
    using MessageMigrationMap =
      std::map<std::string, std::unique_ptr<faabric::MessageBatch>>;

    void calculateMaxReplicas(
      const std::map<std::string, faabric::batch_scheduler::ScheduledOperator>&
        scheduledOperatorMap);

    /**
     * ModeFlux: decide whether a request for unit `unitKey` may run here, the
     * first time a request for that unit arrives, and bring the unit's
     * function state into being if so.
     *
     * ModeFlux pre-creates nothing -- the planner places no state and sends
     * no state-info broadcast -- so the arriving request is what creates the
     * state it addresses. Units handed off are caught earlier, by
     * divertMessageFlux. What is left is checked against Redis, the
     * authority on ownership: a request whose unit Redis gives to another
     * worker was routed on a stale view and must not run here, or it would
     * run against state this worker does not hold.
     *
     * A partitioned operator's paridx is split by shard across workers, so
     * its FunctionState is created without the per-paridx ownership check and
     * holds only the keys of the shards owned here.
     *
     * Returns the owner to forward the request to, or an empty string to
     * queue it here. Stateless operators and known units are always kept.
     */
    std::string admitMessageFlux(const faabric::Message& msg,
                                 const std::string& userFuncPar,
                                 const std::string& unitKey);

    /**
     * ModeFlux only: one line naming every paridx's executors as free/total,
     * plus the worker-wide total.
     *
     * Logged from the blocked path of executorAvailable, where one paridx has
     * hit its own cap. The whole worker is listed rather than just that paridx
     * because the cap is per paridx and the worker has no ceiling of its own:
     * what you want to see is how much the rest of the worker is already
     * carrying. Throttled to one line a second -- the caller runs per queue
     * every batchCheckPeriod.
     */
    void logFluxExecutorCensus(const std::string& blockedFunc);

    void createLocalState(
      const std::map<std::string, faabric::batch_scheduler::FunctionStateInfo>&
        statesInfo);

    // State and Message Migration
    // MAP<HOST IP, <FUNCTION_PAR, Serialized Data>>
    StateMigrationMap packState(
      const std::map<std::string, faabric::batch_scheduler::FunctionStateInfo>&
        statesInfo);

    MessageMigrationMap packMessage();

    void transferData(int migrationVersion,
                      StateMigrationMap stateMap,
                      MessageMigrationMap msgMap,
                      std::set<std::string> migrationDestinations);

    void updateActiveHosts(
      const std::map<std::string, faabric::batch_scheduler::ScheduledOperator>&
        scheduledOperatorMap);

    // ==========================================
    // VM CPU Monitor
    // ==========================================
    std::thread cpuMonitorThread;
    std::atomic<bool> stopCpuMonitor{ false };
    std::shared_mutex vmCpuHistoryMx;
    std::deque<double> vmCpuHistory;

    void cpuMonitorLoop();
};
}
