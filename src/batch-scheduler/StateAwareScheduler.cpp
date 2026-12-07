#include <faabric/batch-scheduler/SchedulingDecision.h>
#include <faabric/batch-scheduler/StateAwareScheduler.h>
#include <faabric/state/FunctionStateClient.h>
#include <faabric/util/batch.h>
#include <faabric/util/logging.h>
#include <faabric/util/random.h>
// #include <faabric/util/map.h>
#include <faabric/util/serialization.h>
#include <faabric/util/string_tools.h>

#include <algorithm>
#include <cmath>
#include <functional>
#include <limits>
#include <numeric>
#include <sstream>

#define MAIN_KEY_PREFIX "main_"

namespace faabric::batch_scheduler {

// Shared contiguous Binpack bin-fill helper (defined below). Lays
// (operator, reqResource) pairs onto a tape of unit-capacity slots.
static std::map<std::string, std::map<int, double>> binpackTapeFill(
  const std::vector<std::pair<std::string, double>>& ordered,
  int numSlots);

/* Virtual functions which must be implemented. However, it is not used in
 * StateAwareScheduler.
 */

std::shared_ptr<SchedulingDecision> StateAwareScheduler::makeSchedulingDecision(
  HostMap& hostMap,
  const InFlightReqs& inFlightReqs,
  std::shared_ptr<BatchExecuteRequest> req)
{
    auto decision = std::make_shared<SchedulingDecision>(req->appid(), 0);

    SPDLOG_ERROR(
      "makeSchedulingDecision function Not implemented in StateAwareScheduler");
    throw std::runtime_error(
      "makeSchedulingDecision function Not implemented in StateAwareScheduler");

    return decision;
}

bool StateAwareScheduler::isFirstDecisionBetter(
  std::shared_ptr<SchedulingDecision> decisionA,
  std::shared_ptr<SchedulingDecision> decisionB)
{
    SPDLOG_ERROR(
      "isFirstDecisionBetter function Not implemented in StateAwareScheduler");
    throw std::runtime_error(
      "isFirstDecisionBetter function Not implemented in StateAwareScheduler");
    return true;
}

std::vector<Host> StateAwareScheduler::getSortedHosts(
  HostMap& hostMap,
  const InFlightReqs& inFlightReqs,
  std::shared_ptr<faabric::BatchExecuteRequest> req,
  const DecisionType& decisionType)
{
    std::vector<Host> sortedHosts;
    SPDLOG_ERROR(
      "getSortedHosts function Not implemented in StateAwareScheduler");
    throw std::runtime_error(
      "getSortedHosts function Not implemented in StateAwareScheduler");
    return sortedHosts;
}

// ------------------------------------------
// The following functions are implemented in StateAwareScheduler
// ------------------------------------------

std::string to_string(const faabric::batch_scheduler::FunctionStateInfo& info)
{
    std::ostringstream oss;
    oss << "FunctionStateInfo {\n"
        << "  functionName: " << info.functionName << "\n"
        << "  partitionBy: " << info.partitionBy << "\n"
        << "  stateKey: " << info.stateKey << "\n"
        << "  parallelism: " << info.parallelism << "\n"
        << "  stateHost: {";

    bool first = true;
    for (const auto& entry : info.stateHost) {
        if (!first) {
            oss << ", ";
        }
        oss << entry.first << ": " << entry.second;
        first = false;
    }
    oss << "}\n}";
    return oss.str();
}

// Now, we only register the state to the Redis.
bool registerStateToRedis(const std::string& userFunctionParIdx,
                          const std::string& host)
{
    SPDLOG_INFO(
      "Registering state {} to host {} on Redis", userFunctionParIdx, host);
    // Update Redis Information
    redis::Redis& redis = redis::Redis::getState();
    std::string mainKey = MAIN_KEY_PREFIX + userFunctionParIdx;
    std::vector<uint8_t> mainIPBytes = faabric::util::stringToBytes(host);
    redis.set(mainKey, mainIPBytes);
    return true;
}

void deleteStateFromRedis(const std::string& userFunctionParIdx)
{
    SPDLOG_INFO("Deleting state {} from Redis", userFunctionParIdx);
    // Get the Redis instance
    redis::Redis& redis = redis::Redis::getState();
    // Construct the key using the same prefix as for registration
    std::string mainKey = MAIN_KEY_PREFIX + userFunctionParIdx;
    // Delete the key from Redis.
    // Assuming redis.del returns a bool indicating success.
    redis.del(mainKey);
}

// ------------------------------------------
// Base functions
// ------------------------------------------
unsigned int StateAwareScheduler::getNextCounter(const std::string& userFunc)
{
    return counterOf(userFunc)->fetch_add(1u, std::memory_order_relaxed);
}

std::shared_ptr<std::atomic_uint> StateAwareScheduler::counterOf(
  const std::string& userFunc)
{
    // Grab—or create—the atomic counter under lock
    std::shared_ptr<std::atomic_uint> counterPtr;
    // 1) Try to find under a shared (reader) lock
    {
        faabric::util::SharedLock lock(counterMx);
        auto it = counterTable.find(userFunc);
        if (it != counterTable.end()) {
            counterPtr = it->second;
        }
    }

    // 2) If not found, take exclusive lock to insert
    if (!counterPtr) {
        faabric::util::FullLock lock(counterMx);
        // Double-check in case someone else inserted meanwhile
        auto& slot = counterTable[userFunc];
        if (!slot) {
            slot = std::make_shared<std::atomic_uint>(0u);
        }
        counterPtr = slot;
    }

    return counterPtr;
}

/*
HERE is the logic of registering function state to the host.
BEFORE COMPILE
write funcStateRegMap: records function state functions and their partition info
--- These two maps should never be changed after the initialization.
INITIALIZING
When stateful function is invoked first time. It would initialize the function
state with parallelism 1
Faasmctl stream.scale can change the parallelism:
When parallelism is not initlized, it only register new parallelism
Otherwise, it will increase the parallelism and repartition function state
*/

// We register the function state in the functionStateRegister map.

bool StateAwareScheduler::registerApp(
  std::unique_ptr<batch_scheduler::Application> app)
{
    faabric::util::FullLock lock(scheduleMx);

    SPDLOG_INFO("Planner received request to register application {}",
                app->getName());
    application = std::move(app);
    application->displayApplication();
    application->buildInvertConnections();

    // ModeFlux: what routing needs from the DAG, read off it once.
    //
    // Which requests run where an operator runs: a chained stateless call
    // stays on the worker that made it, so an operator's stateless children
    // run where it runs -- whoever else calls them too.
    auto dag = std::make_shared<FluxDag>();
    std::unordered_map<std::string, std::unordered_set<std::string>> callers;
    for (const auto& [src, dests] : application->getConnections()) {
        for (const auto& dest : dests) {
            callers[dest].insert(src);
        }
    }
    const auto& nodes = application->getNodes();
    for (const auto& [src, dests] : application->getConnections()) {
        std::unordered_set<std::string> seen;
        for (const auto& dest : dests) {
            auto nodeIt = nodes.find(dest);
            if (nodeIt == nodes.end() ||
                nodeIt->second->type != NodeType::STATELESS ||
                !seen.insert(dest).second) {
                continue;
            }
            dag->localChildren[src].push_back(dest);
            dag->localChildOps.insert(dest);
            if (callers[dest].size() > 1) {
                dag->sharedChildOps.insert(dest);
            }
        }
    }
    for (const auto& [name, node] : nodes) {
        if (node->type != NodeType::STATELESS) {
            dag->statefulOps.insert(name);
        }
    }
    fluxDag = std::move(dag);
    return true;
}

std::shared_ptr<const StateAwareScheduler::FluxDag>
StateAwareScheduler::getFluxDag()
{
    faabric::util::SharedLock lock(scheduleMx);
    return fluxDag;
}

void StateAwareScheduler::initApp(const HostMap& hostMap)
{
    // ModeFlux places nothing at registration time. Distributing the DAG is
    // the whole of registration: every operator's kind, partition key and
    // shard count are read back off that DAG when a request is routed, and a
    // shard's owner is claimed in Redis the first time one is. Registering
    // states here would pre-place exactly what ModeFlux exists to place late.
    if (scheduleMode == ModeFlux) {
        SPDLOG_INFO("Flux skips state registration; state is placed on demand");
        return;
    }

    faabric::util::FullLock lock(scheduleMx);

    // 1. Register the states
    for (auto& [nodeName, nodePtr] : application->getNodes()) {
        auto node = *nodePtr;
        if (node.type == batch_scheduler::NodeType::STATELESS) {
            continue;
        }
        registerFunctionState(node, hostMap);
    }
}

bool StateAwareScheduler::registerFunctionState(Node& node,
                                                const HostMap& hostMap)
{
    SPDLOG_INFO("Registering function state {} with partitioning by {}",
                node.name,
                node.partitionBy);

    std::string userFunction = node.name;
    std::string partitionBy = node.partitionBy;
    auto type = node.type;
    std::string stateKey;
    if (type == batch_scheduler::NodeType::PARTITIONED_STATEFUL) {
        stateKey = "Unknown";
    } else {
        stateKey = "None";
    }

    if (partitionBy == NONE_STRING || stateKey == NONE_STRING) {
        funcStateRegMap[userFunction] = std::make_tuple("", "");
    } else {
        funcStateRegMap[userFunction] = std::make_tuple(partitionBy, stateKey);
    }

    // Initialize the function state with parallelism 1, if not initialized.
    if (!functionParallelism.contains(userFunction)) {
        doRegisterState(hostMap, userFunction);
        if (node.parallelism >= 1) {
            updateFuncStatePar(userFunction, node.parallelism, hostMap);
        }
    }

    return false;
}

void StateAwareScheduler::doRegisterState(const HostMap& hostMap,
                                          std::string userFunc,
                                          int parallelism)
{
    SPDLOG_INFO("Create func {} with parallelism {}", userFunc, parallelism);
    if (parallelism != 1) {
        SPDLOG_ERROR("Parallelism is not 1, it is not supported now");
        return;
    }
    functionParallelism[userFunc] = 1;
    // The default parallelism is 1 and parallelism Idx is 0
    std::string funcParaId = userFunc + "_0";

    // If it is partitioned state, register it.
    std::string partitionBy = std::get<0>(funcStateRegMap[userFunc]);
    std::string stateKey = std::get<1>(funcStateRegMap[userFunc]);
    if (partitionBy != "" && stateKey != "") {
        statePartitionBy[userFunc] = partitionBy;
        stateHashRing[userFunc] =
          std::make_shared<faabric::util::ConsistentHashRing>(
            functionParallelism[userFunc]);
    }

    // ModeFlux does not place state up front. Leaving the owner unset is what
    // makes the first scheduler to route a request for it claim a host in
    // Redis, rather than everyone inheriting a choice made here.
    if (scheduleMode == ModeFlux) {
        return;
    }

    // Assign state to a host.
    int hostIdx =
      stateRbCounter.fetch_add(1, std::memory_order_relaxed) % hostMap.size();
    std::string host = faabric::util::getNthKey(hostMap, hostIdx);
    stateHost[funcParaId] = host;
    // Register the state to the host.
    registerStateToRedis(funcParaId, host);
}

bool StateAwareScheduler::fluxIsPartitioned(const Node& node)
{
    return node.type == NodeType::PARTITIONED_STATEFUL &&
           !node.partitionBy.empty() && node.partitionBy != NONE_STRING;
}

int StateAwareScheduler::fluxParallelism(const Node& node) const
{
    if (node.type == NodeType::PARTITIONED_STATEFUL) {
        return 1;
    }
    return node.parallelism > 0 ? node.parallelism : 1;
}

std::string StateAwareScheduler::fluxUnitKey(const std::string& userFuncPar,
                                             int shardId)
{
    if (shardId < 0) {
        return userFuncPar;
    }
    return userFuncPar + "#" + std::to_string(shardId);
}

std::string StateAwareScheduler::fluxUnitKey(const faabric::Message& msg)
{
    std::string userFuncPar = msg.user() + "_" + msg.function() + "_" +
                              std::to_string(msg.parallelismid());
    return fluxUnitKey(userFuncPar,
                       msg.messagetype() == 2 ? msg.shardid() : -1);
}

std::string StateAwareScheduler::fluxOwnerKey(const std::string& unitKey)
{
    return MAIN_KEY_PREFIX + unitKey;
}

std::string StateAwareScheduler::fluxEpochKey(const std::string& unitKey)
{
    return "flux_epoch_" + unitKey;
}

void StateAwareScheduler::recordOwnerFromRedisFlux(const std::string& unitKey,
                                                   const std::string& owner,
                                                   int64_t epoch)
{
    auto epochIt = stateHostEpoch.find(unitKey);
    int64_t known = epochIt == stateHostEpoch.end() ? 0 : epochIt->second;
    if (stateHost.contains(unitKey) && epoch <= known) {
        // What we have is as new or newer -- learnt from a move report that
        // got here before this read.
        return;
    }
    stateHost[unitKey] = owner;
    stateHostEpoch[unitKey] = epoch;
}

std::pair<std::string, int> StateAwareScheduler::splitFluxUnitKey(
  const std::string& unitKey)
{
    auto hashPos = unitKey.rfind('#');
    if (hashPos == std::string::npos) {
        return { unitKey, -1 };
    }
    return { unitKey.substr(0, hashPos),
             std::stoi(unitKey.substr(hashPos + 1)) };
}

int StateAwareScheduler::fluxShardOfKey(const std::string& userFunc,
                                        const std::string& key)
{
    return fluxShardOfKeyFn(userFunc)(key);
}

std::function<int(const std::string&)> StateAwareScheduler::fluxShardOfKeyFn(
  const std::string& userFunc)
{
    int shards = fluxPartitionShards > 0 ? fluxPartitionShards : 1;
    auto ring = getFluxHashRing(userFunc, shards);
    return [ring](const std::string& key) {
        return ring->getHashAndNode(std::string_view(key)).second;
    };
}

bool StateAwareScheduler::updateStateHostFlux(const std::string& unitKey,
                                              const std::string& host,
                                              int64_t epoch)
{
    faabric::util::FullLock lock(scheduleMx);
    auto epochIt = stateHostEpoch.find(unitKey);
    int64_t known = epochIt == stateHostEpoch.end() ? 0 : epochIt->second;
    if (epoch <= known) {
        return false;
    }
    stateHostEpoch[unitKey] = epoch;
    stateHost.insert_or_assign(unitKey, host);
    SPDLOG_DEBUG("Flux learns {} is on {} (epoch {})", unitKey, host, epoch);
    return true;
}

void StateAwareScheduler::initOperatorStateFlux(const std::string& userFunc,
                                                const Node& node,
                                                const HostMap& hostMap)
{
    {
        faabric::util::SharedLock lock(scheduleMx);
        if (fluxInitialisedOps.contains(userFunc)) {
            return;
        }
    }

    if (hostMap.empty()) {
        SPDLOG_ERROR("Cannot place state for {} with no active hosts",
                     userFunc);
        throw std::runtime_error("No hosts available to own state");
    }

    // Every unit starts on one worker: the operator's home, fixed by whoever
    // routes to it first -- unless an experiment fixes where state goes.
    bool placedStatically = fluxStatePinned();
    std::string home =
      placedStatically ? std::string("static") : fluxHomeOf(userFunc, hostMap);

    int parallelism = fluxParallelism(node);
    std::vector<std::string> units = fluxUnitsOf(userFunc, node);

    // Claim the whole set, in one Redis round trip, before taking the lock:
    // holding scheduleMx across it would serialise all routing on this host.
    // Two schedulers initialising the same operator propose identical owners,
    // so whoever wins each SETNX the result is the same.
    //
    // Each claim also reads back the unit's epoch: a unit claimed long ago may
    // have moved since, and recording the owner with its real epoch keeps an
    // older move report arriving later from winning over it.
    std::vector<std::pair<std::string, std::string>> keys;
    keys.reserve(units.size());
    std::vector<std::string> proposed;
    for (const auto& unit : units) {
        keys.emplace_back(fluxOwnerKey(unit), fluxEpochKey(unit));
        proposed.push_back(placedStatically ? fluxStaticOwner(unit, hostMap)
                                            : home);
    }
    auto claimed =
      redis::Redis::getState().claimOrGetManyWithEpoch(keys, proposed);
    std::map<std::string, std::pair<std::string, int64_t>> owners;
    std::map<std::string, int> unitsPerOwner;
    for (size_t i = 0; i < units.size(); i++) {
        unitsPerOwner[claimed[i].first]++;
        owners[units[i]] = std::move(claimed[i]);
    }

    std::ostringstream oss;
    bool first = true;
    for (const auto& [owner, count] : unitsPerOwner) {
        if (!first) {
            oss << ", ";
        }
        first = false;
        oss << owner << ":" << count;
    }
    SPDLOG_INFO("Flux places {} ({} units) on {}: {}",
                userFunc,
                units.size(),
                home,
                oss.str());

    faabric::util::FullLock lock(scheduleMx);
    for (const auto& [unit, ownerAndEpoch] : owners) {
        recordOwnerFromRedisFlux(
          unit, ownerAndEpoch.first, ownerAndEpoch.second);
    }
    functionParallelism[userFunc] = parallelism;
    fluxInitialisedOps.insert(userFunc);
}

std::string StateAwareScheduler::fluxStaticOwner(const std::string& unitKey,
                                                 const HostMap& hostMap)
{
    int mode = fluxStaticPlacement.load();
    if (mode == 0 || hostMap.empty()) {
        return "";
    }
    std::vector<const std::string*> hosts;
    hosts.reserve(hostMap.size());
    for (const auto& [ip, host] : hostMap) {
        hosts.push_back(&ip);
    }
    int n = static_cast<int>(hosts.size());

    auto [userFuncPar, shardId] = splitFluxUnitKey(unitKey);
    auto [user, func, parStr] = faabric::util::splitUserFuncPar(userFuncPar);
    int index = shardId >= 0 ? shardId : std::stoi(parStr);
    if (mode == 1) {
        return *hosts[index % n];
    }

    // By operator: its units over its own run of workers.
    std::string userFunc = user + "_" + func;
    std::pair<int, int> run{ 0, n };
    {
        faabric::util::SharedLock lock(scheduleMx);
        auto layout = fluxStaticByOpLayout(n);
        auto it = layout.find(userFunc);
        if (it == layout.end()) {
            return *hosts[index % n];
        }
        run = it->second;
    }
    auto [start, width] = run;
    return *hosts[(start + index % width) % n];
}

std::vector<std::string> StateAwareScheduler::fluxUnitsOf(
  const std::string& userFunc,
  const Node& node) const
{
    std::vector<std::string> units;
    if (fluxIsPartitioned(node)) {
        int shards = fluxPartitionShards > 0 ? fluxPartitionShards : 1;
        for (int shard = 0; shard < shards; shard++) {
            units.push_back(fluxUnitKey(userFunc + "_0", shard));
        }
    } else {
        int parallelism = fluxParallelism(node);
        for (int idx = 0; idx < parallelism; idx++) {
            units.push_back(userFunc + "_" + std::to_string(idx));
        }
    }
    return units;
}

std::map<std::string, std::pair<int, int>>
StateAwareScheduler::fluxStaticByOpLayout(int n) const
{
    std::map<std::string, std::pair<int, int>> layout;
    if (!application || n <= 0) {
        return layout;
    }

    struct Op
    {
        const std::string* name;
        double work;
        int maxWorkers;
        int workers = 1;
    };
    std::vector<Op> ops;
    double measured = 0;
    for (const auto& [name, work] : fluxStaticWork) {
        measured += std::max(0.0, work);
    }
    for (const auto& [name, node] : application->getNodes()) {
        if (node->type == NodeType::STATELESS) {
            continue;
        }
        double work = std::max(1, node->parallelism);
        if (measured > 0) {
            auto it = fluxStaticWork.find(name);
            work = it != fluxStaticWork.end() ? std::max(0.0, it->second) : 0;
        }
        int units = fluxIsPartitioned(*node) ? std::max(1, fluxPartitionShards)
                                             : fluxParallelism(*node);
        ops.push_back({ &name, work, std::min(units, n) });
    }
    int m = static_cast<int>(ops.size());
    if (m == 0) {
        return layout;
    }

    if (m > n) {
        std::vector<int> order(m);
        std::iota(order.begin(), order.end(), 0);
        std::stable_sort(order.begin(), order.end(), [&](int a, int b) {
            return ops[a].work > ops[b].work;
        });
        std::vector<double> load(n, 0);
        for (int i : order) {
            int host = static_cast<int>(
              std::min_element(load.begin(), load.end()) - load.begin());
            load[host] += ops[i].work;
            layout[*ops[i].name] = { host, 1 };
        }
        return layout;
    }

    for (int left = n - m; left > 0; left--) {
        int best = -1;
        double bestLoad = -1;
        for (int i = 0; i < m; i++) {
            if (ops[i].workers >= ops[i].maxWorkers) {
                continue;
            }
            double perWorker = ops[i].work / ops[i].workers;
            if (perWorker > bestLoad) {
                best = i;
                bestLoad = perWorker;
            }
        }
        if (best < 0) {
            // Every operator on as many workers as it has units.
            break;
        }
        ops[best].workers++;
    }
    int start = 0;
    for (const auto& op : ops) {
        layout[*op.name] = { start, op.workers };
        start += op.workers;
    }
    return layout;
}

void StateAwareScheduler::placeStaticStateFlux(const HostMap& hostMap)
{
    if (scheduleMode != ModeFlux || !isplanner || !fluxStatePinned() ||
        hostMap.empty() || fluxStaticPlaced.load(std::memory_order_acquire)) {
        return;
    }

    std::vector<std::pair<std::string, std::shared_ptr<Node>>> ops;
    std::map<std::string, std::pair<int, int>> layout;
    std::map<std::string, double> work;
    {
        faabric::util::SharedLock lock(scheduleMx);
        if (!application) {
            return;
        }
        for (const auto& [name, node] : application->getNodes()) {
            if (node->type != NodeType::STATELESS) {
                ops.emplace_back(name, node);
            }
        }
        layout = fluxStaticByOpLayout(static_cast<int>(hostMap.size()));
        work = fluxStaticWork;
    }
    for (const auto& [name, node] : ops) {
        initOperatorStateFlux(name, *node, hostMap);
    }
    fluxStaticPlaced.store(true, std::memory_order_release);

    if (fluxStaticPlacement.load() != 2) {
        return;
    }
    double total = 0;
    for (const auto& [name, w] : work) {
        total += std::max(0.0, w);
    }
    for (const auto& [name, run] : layout) {
        auto it = work.find(name);
        double share =
          total > 0 && it != work.end() ? std::max(0.0, it->second) / total : 0;
        SPDLOG_INFO("Flux static by operator: {} on workers {}..{} of {} ({}, "
                    "work share {:.3f}, {:.3f} per worker)",
                    name,
                    run.first,
                    run.first + run.second - 1,
                    hostMap.size(),
                    total > 0 ? "measured" : "declared parallelism",
                    share,
                    share / run.second);
    }
}

void StateAwareScheduler::replaceStaticStateFlux(
  const HostMap& hostMap,
  std::map<std::string, double> work)
{
    if (scheduleMode != ModeFlux || !isplanner || !fluxStatePinned()) {
        return;
    }

    std::vector<std::string> keys;
    {
        faabric::util::FullLock lock(scheduleMx);
        double total = 0;
        for (const auto& [name, w] : work) {
            total += std::max(0.0, w);
        }
        if (total > 0) {
            fluxStaticWork = std::move(work);
        } else {
            SPDLOG_WARN("Flux static placement: no work measured, placing by "
                        "declared parallelism");
        }
        if (application) {
            for (const auto& [name, node] : application->getNodes()) {
                if (node->type == NodeType::STATELESS) {
                    continue;
                }
                for (const auto& unit : fluxUnitsOf(name, *node)) {
                    keys.push_back(fluxOwnerKey(unit));
                    keys.push_back(fluxEpochKey(unit));
                }
            }
        }
        fluxInitialisedOps.clear();
        stateHost.clear();
        stateHostEpoch.clear();
    }
    redis::Redis::getState().delMany(keys);
    fluxStaticPlaced.store(false, std::memory_order_release);
    SPDLOG_INFO("Flux static placement: cleared the owners of {} units, "
                "placing them again",
                keys.size() / 2);
    placeStaticStateFlux(hostMap);
}

std::string StateAwareScheduler::resolveStateHost(
  const std::string& userFuncPar,
  const HostMap& hostMap)
{
    {
        faabric::util::SharedLock lock(scheduleMx);
        auto it = stateHost.find(userFuncPar);
        if (it != stateHost.end()) {
            return it->second;
        }
    }

    // Every other mode pins state during scheduleApp, so not finding it here
    // means something upstream failed rather than that it is ours to place.
    if (scheduleMode != ModeFlux) {
        SPDLOG_ERROR("StateHost for {} is not initialized", userFuncPar);
        throw std::runtime_error("StateHost is not initialized");
    }

    if (hostMap.empty()) {
        SPDLOG_ERROR("Cannot claim state {} with no active hosts",
                     userFuncPar);
        throw std::runtime_error("No hosts available to own state");
    }

    // Nobody here knows who owns this yet, so claim it. Redis decides, which
    // keeps the planner and every worker scheduler agreeing on one owner.
    // NB - deliberately outside the lock: this is a network round trip, and
    // holding scheduleMx across it would serialise all routing on this host.
    // Propose the operator's home: where the rest of its units started --
    // or, under a static placement, where this unit belongs.
    std::string candidate = fluxStaticOwner(userFuncPar, hostMap);
    if (candidate.empty()) {
        std::string unitUserFuncPar = splitFluxUnitKey(userFuncPar).first;
        auto [user, func, parStr] =
          faabric::util::splitUserFuncPar(unitUserFuncPar);
        candidate = fluxHomeOf(user + "_" + func, hostMap);
    }
    redis::Redis& redis = redis::Redis::getState();
    auto [owner, epoch] = redis.claimOrGetWithEpoch(
      fluxOwnerKey(userFuncPar), fluxEpochKey(userFuncPar), candidate);

    SPDLOG_INFO("Resolved state {} to host {} (proposed {}, epoch {})",
                userFuncPar,
                owner,
                candidate,
                epoch);

    faabric::util::FullLock lock(scheduleMx);
    // Another thread, or a move report, may have filled this in while we were
    // in Redis. The newer epoch wins either way.
    recordOwnerFromRedisFlux(userFuncPar, owner, epoch);
    return stateHost.at(userFuncPar);
}

bool StateAwareScheduler::updateFuncStatePar(const std::string& userFunction,
                                             int newPar,
                                             const HostMap& hostMap)
{
    SPDLOG_INFO("Scheduler update {} parallelism to {}", userFunction, newPar);

    if (functionParallelism.find(userFunction) == functionParallelism.end()) {
        SPDLOG_ERROR("Function {} is not stateful function", userFunction);
        return false;
    }

    if (newPar > functionParallelism[userFunction]) {
        increaseFuncStatePar(
          userFunction, newPar - functionParallelism[userFunction], hostMap);
        return true;
    }

    if (newPar < functionParallelism[userFunction]) {
        SPDLOG_ERROR("Decrease parallelism is not supported now.");
        throw std::runtime_error("Decrease parallelism is not supported now");
        return false;
    }

    return false;
}

// TODO - change it to increase or decrease function parallelism. It should
// return the old stateHost instead of the true/false
// This function is only used when initializing the function state.
// It not only update the function parallelism info in schueduler, but also
// update info in redis
void StateAwareScheduler::increaseFuncStatePar(const std::string& userFunction,
                                               int numIncrease,
                                               const HostMap& hostMap)
{
    SPDLOG_INFO("Increase {} parallelism for {}", numIncrease, userFunction);

    // Construct userFunctionIdx for new parallelism level
    for (int i = 0; i < numIncrease; i++) {
        int idx = functionParallelism[userFunction] + i;
        std::string userFunctionIdx = userFunction + "_" + std::to_string(idx);

        // Step 1: Count user-specific and total states for each host
        std::map<std::string, int> userFuncCount;
        std::map<std::string, int> totalStateCount;

        for (const auto& [host, _] : hostMap) {
            userFuncCount[host] = 0;
            totalStateCount[host] = 0;
        }

        for (const auto& [userFuncParallelism, host] : stateHost) {
            if (userFuncParallelism.find(userFunction + "_") !=
                std::string::npos) {
                userFuncCount[host]++;
            }
            totalStateCount[host]++;
        }

        // Step 2: Select host with minimum `userFuncCount` and tie-break with
        // `totalStateCount`
        std::string minHost;
        int minUserFuncCount = std::numeric_limits<int>::max();
        int minTotalCount = std::numeric_limits<int>::max();

        for (const auto& [host, _] : hostMap) {
            if ((userFuncCount[host] < minUserFuncCount) ||
                (userFuncCount[host] == minUserFuncCount &&
                 totalStateCount[host] < minTotalCount)) {
                minUserFuncCount = userFuncCount[host];
                minTotalCount = totalStateCount[host];
                minHost = host;
            }
        }

        // Check if a host was found
        if (minHost.empty()) {
            SPDLOG_ERROR("No host found for the new parallelism level");
            return;
        }

        SPDLOG_INFO(
          "Assigning new parallelism {} to {}", userFunctionIdx, minHost);

        // Step 3: Assign the selected host to the new parallelism level
        stateHost[userFunctionIdx] = minHost;

        // Step 4: Update Redis Information and register the state
        std::string partitionBy = std::get<0>(funcStateRegMap[userFunction]);
        std::string stateKey = std::get<1>(funcStateRegMap[userFunction]);
        registerStateToRedis(userFunction + "_" + std::to_string(idx), minHost);
    }

    functionParallelism[userFunction] += numIncrease;
    SPDLOG_INFO("New parallelism for {} is {}",
                userFunction,
                functionParallelism[userFunction]);

    // If the state is partitioned, update the Hash method.
    // It is ok to use default construct function. Because before running, the
    // weight for each parallelism are the same.
    if (statePartitionBy.contains(userFunction)) {
        // Change the state hashing ring
        stateHashRing[userFunction] =
          std::make_shared<faabric::util::ConsistentHashRing>(
            functionParallelism[userFunction]);
    }
}

// std::string StateAwareScheduler::scheduleStatelessMessageRBHost(
//   std::string& userFunc,
//   const HostMap& hostMap,
//   const std::unique_ptr<Message>& msg)
// {
//     auto counter = getNextCounter(userFunc);
//     int hostIdx = counter % hostMap.size();
//     std::string host = faabric::util::getNthKey(hostMap, hostIdx);
//     msg->set_messagetype(0);
//     return host;
// }

std::string StateAwareScheduler::scheduleStatelessMessageApportion(
  std::string& userFunc,
  const HostMap& hostMap,
  const std::unique_ptr<Message>& msg)
{
    std::string host = "unknown";
    std::string userFuncPar = userFunc + "_0";
    auto shceduledOperator =
      getScheduledOperatorOrThrow(scheduledOperatorsMap, userFunc);
    if (shceduledOperator.isCollocate) {
        // If the optsCollocateMap contains the userFunc. We will try to
        // collocate it with the state.
        std::string collocateFunc = shceduledOperator.collocateWith;
        auto parallelismInfo = getHashAndParallelismIndex(collocateFunc, *msg);
        std::string collocateUserFuncPar =
          collocateFunc + "_" + std::to_string(parallelismInfo.parallelismIdx);
        std::string collocateHost =
          resolveStateHost(collocateUserFuncPar, hostMap);
        host = runtimeSummary.getHost(userFuncPar, collocateHost);
    } else {
        // Otherwise the request by using round robin.
        auto localCounter = getNextCounter(userFunc);
        host = runtimeSummary.getHost(userFuncPar, localCounter);
    }
    msg->set_messagetype(0);
    return host;
}

std::string StateAwareScheduler::scheduleStatelessMessageRoundRobin(
  std::string& userFunc,
  const HostMap& hostMap,
  const std::unique_ptr<Message>& msg)
{
    std::string host = "unknown";
    std::string userFuncPar = userFunc + "_0";
    auto shceduledOperator =
      getScheduledOperatorOrThrow(scheduledOperatorsMap, userFunc);

    // Otherwise the request by using round robin.
    auto localCounter = getNextCounter(userFunc);
    host = runtimeSummary.getHost(userFuncPar, localCounter);

    msg->set_messagetype(0);
    return host;
}

std::string StateAwareScheduler::scheduleStatelessMessageLocal(
  std::string& userFunc,
  const HostMap& hostMap,
  const std::unique_ptr<Message>& msg)
{
    std::string host = localHost;
    msg->set_messagetype(0);
    return host;
}

namespace {
// user_func_par -> user_func
std::string operatorOfQueue(const std::string& queueKey)
{
    auto pos = queueKey.rfind('_');
    return pos == std::string::npos ? queueKey : queueKey.substr(0, pos);
}

// Queued work on a worker as it reported: requests times the executor time
// one takes, per queue. A queue whose time is unmeasured there takes the
// cluster's average.
double queuedWorkUs(const std::map<std::string, faabric::WorkerStats>& stats,
                    const faabric::WorkerStats& workerStats)
{
    double workUs = 0;
    const auto& slotTimes = workerStats.paridxslottimeus();
    for (const auto& [queueKey, depth] : workerStats.instancequeuenum()) {
        if (depth <= 0) {
            continue;
        }
        auto it = slotTimes.find(queueKey);
        double slotTimeUs =
          it != slotTimes.end() && it->second > 0
            ? it->second
            : StateAwareScheduler::clusterSlotTimeUs(stats, queueKey);
        workUs += depth * slotTimeUs;
    }
    return workUs;
}
}

void StateAwareScheduler::setClusterWorkerStats(
  std::map<std::string, faabric::WorkerStats>&& stats)
{
    // What was routed since the last round is in these stats now.
    int64_t nowUs = faabric::util::getGlobalClock().epochMicros();
    double roundUs = 0;
    {
        std::lock_guard<std::mutex> lock(fluxAssignedMx);
        fluxAssignedSinceStats.clear();
        roundUs = fluxLastStatsUs > 0 ? nowUs - fluxLastStatsUs : 0;
        // Planner: how the input rate has moved since the round these stats
        // measured -- its last kFluxInputRateWindowMs against the whole
        // round -- to scale the stateful arrivals they report by.
        if (isplanner && scheduleMode == ModeFlux && roundUs > 0) {
            int64_t windowUs = std::min<int64_t>(
              static_cast<int64_t>(roundUs), kFluxInputRateWindowMs * 1000);
            double inRound = 0;
            double inWindow = 0;
            for (const auto& [atUs, inputs] : fluxInputLog) {
                if (atUs >= nowUs - roundUs) {
                    inRound += inputs;
                }
                if (atUs >= nowUs - windowUs) {
                    inWindow += inputs;
                }
            }
            double roundRate = inRound / roundUs;
            double windowRate = inWindow / windowUs;
            fluxInputScale.store(
              roundRate > 0 ? std::clamp(windowRate / roundRate, 0.25, 4.0)
                            : 1.0,
              std::memory_order_relaxed);
        }
        fluxInputLog.clear();
        fluxStartupHost.clear();
        pheromoneAssigned.clear();
        // An empty round is a flush: what came before says nothing.
        fluxLastStatsUs = stats.empty() ? 0 : nowUs;
    }

    // Every worker reports the shards it has handed off. Folding all of them
    // in, newest epoch winning, is how the planner and every other worker
    // learn where a moved shard lives now.
    if (scheduleMode == ModeFlux) {
        for (const auto& [ip, workerStats] : stats) {
            for (const auto& move : workerStats.shardmoves()) {
                updateStateHostFlux(
                  fluxUnitKey(move.userfuncpar(), move.shardid()),
                  move.host(),
                  move.epoch());
            }
        }
    }

    // Each worker's room for routing, from these stats -- unless it replied
    // within the last few windows, which says more than stats a round old.
    if (scheduleMode == ModeFlux && fluxOwnsUnits()) {
        double tauUs = fluxAdmitWaitUs();
        double scale = fluxInputRateScale();
        std::lock_guard<std::mutex> lock(fluxOffloadMx);
        if (stats.empty()) {
            fluxAdmit.clear();
        }
        for (const auto& [ip, workerStats] : stats) {
            auto it = fluxAdmit.find(ip);
            if (it == fluxAdmit.end() ||
                nowUs - it->second.atUs >= kFluxAdmitReplyWindows * tauUs) {
                fluxAdmit[ip] = fluxAdmitOf(workerStats, tauUs, scale, nowUs);
            }
        }
    }

    auto snapshot = std::make_shared<FluxClusterSnapshot>();
    snapshot->stats = std::move(stats);
    snapshot->roundUs = roundUs;
    snapshot->dag = getFluxDag();
    if (scheduleMode == ModeFlux) {
        // Hosts in the order clusterSlotTimeUs visits them, so the means come
        // out the same to the last bit.
        std::unordered_map<std::string, std::pair<double, int>> slotTimeSums;
        for (const auto& [ip, workerStats] : snapshot->stats) {
            for (const auto& [queueKey, slotTimeUs] :
                 workerStats.paridxslottimeus()) {
                if (slotTimeUs > 0) {
                    auto& [sum, n] = slotTimeSums[queueKey];
                    sum += slotTimeUs;
                    n++;
                }
            }
            auto& operators = snapshot->operators[ip];
            auto& presence = snapshot->presence[ip];
            const auto& running = workerStats.paridxrunning();
            for (const auto& [queueKey, depth] :
                 workerStats.instancequeuenum()) {
                std::string userFunc = operatorOfQueue(queueKey);
                operators.insert(userFunc);
                auto runningIt = running.find(queueKey);
                presence[userFunc] +=
                  depth + (runningIt == running.end() ? 0 : runningIt->second);
            }
        }
        for (const auto& [queueKey, sumAndCount] : slotTimeSums) {
            snapshot->slotTimeUs[queueKey] =
              sumAndCount.first / sumAndCount.second;
        }
        computeDownstreamWorkFlux(*snapshot);
        computeOperatorActivityFlux(*snapshot);
    }
    std::shared_ptr<const FluxClusterSnapshot> done = std::move(snapshot);

    // The planner keeps the rounds of its metrics window for merges. A
    // round with no length -- the first after a flush -- says nothing of a
    // rate, and an empty round is a flush: what came before is gone.
    if (isplanner && scheduleMode == ModeFlux) {
        std::lock_guard<std::mutex> lock(fluxHistoryMx);
        if (done->stats.empty()) {
            fluxHistory.clear();
            fluxStatsClockUs = 0;
            fluxMergeAdvisedAtUs.clear();
        } else if (done->roundUs > 0) {
            fluxHistory.push_back(done);
            fluxStatsClockUs += done->roundUs;
            double spanUs = 0;
            for (const auto& round : fluxHistory) {
                spanUs += round->roundUs;
            }
            while (fluxHistory.size() > 1 &&
                   spanUs - fluxHistory.front()->roundUs >=
                     kFluxMergeWindowSec * 1e6) {
                spanUs -= fluxHistory.front()->roundUs;
                fluxHistory.pop_front();
            }
        }
    }

    faabric::util::FullLock lock(clusterWorkerStatsMx);
    clusterSnapshot = std::move(done);
}

void StateAwareScheduler::computeOperatorActivityFlux(
  FluxClusterSnapshot& snapshot)
{
    double roundUs = snapshot.roundUs > 0 ? snapshot.roundUs : 1e6;
    double roundSec = roundUs / 1e6;
    for (const auto& [ip, workerStats] : snapshot.stats) {
        auto& rates = snapshot.opRatePerSec[ip];
        auto& work = snapshot.opWorkUs[ip];
        auto& chainWork = snapshot.opChainWorkUs[ip];
        const auto& finished = workerStats.paridxratepersec();
        const auto& slotTimes = workerStats.paridxslottimeus();
        for (const auto& [queueKey, depth] : workerStats.instancequeuenum()) {
            auto rateIt = finished.find(queueKey);
            double ratePerSec = rateIt == finished.end() ? 0 : rateIt->second;
            double requests = ratePerSec * roundSec + std::max(0, depth);
            if (requests <= 0) {
                continue;
            }
            std::string userFunc = operatorOfQueue(queueKey);
            rates[userFunc] += requests / roundSec;
            auto slotIt = slotTimes.find(queueKey);
            double slotTimeUs = slotIt != slotTimes.end() && slotIt->second > 0
                                  ? slotIt->second
                                  : snapshot.slotTimeOf(queueKey);
            if (slotTimeUs > 0) {
                work[userFunc] += requests * slotTimeUs;
                chainWork[userFunc] +=
                  requests * (slotTimeUs + snapshot.downstreamOf(userFunc));
            }
        }

        snapshot.demandUs[ip] =
          demandWorkUsFlux(workerStats, roundUs, fluxInputRateScale());
        snapshot.capacityUs[ip] = capacitySlotsFlux(workerStats) * roundUs;
        auto& held = snapshot.heldUnits[ip];
        for (const auto& [userFunc, units] : workerStats.fluxheldunits()) {
            if (units > 0) {
                held[userFunc] = units;
            }
        }
    }
}

void StateAwareScheduler::computeDownstreamWorkFlux(
  FluxClusterSnapshot& snapshot)
{
    // Which children run where each operator runs: from registration.
    // Ablated, nothing downstream is counted.
    const auto& children = snapshot.dag->localChildren;
    if (children.empty() || fluxDisabled(kFluxDisableDownstream)) {
        return;
    }

    // Per operator, over the whole cluster: requests finished per second, and
    // the executor time one takes, weighted by where they finished. Each
    // request finishes once, wherever it went.
    std::unordered_map<std::string, double> throughput;
    std::unordered_map<std::string, double> slotTimeUs;
    for (const auto& [ip, workerStats] : snapshot.stats) {
        const auto& slotTimes = workerStats.paridxslottimeus();
        for (const auto& [queueKey, ratePerSec] :
             workerStats.paridxratepersec()) {
            auto it = slotTimes.find(queueKey);
            double queueSlotUs = it != slotTimes.end() && it->second > 0
                                   ? it->second
                                   : snapshot.slotTimeOf(queueKey);
            if (ratePerSec <= 0 || queueSlotUs <= 0) {
                continue;
            }
            std::string userFunc = operatorOfQueue(queueKey);
            throughput[userFunc] += ratePerSec;
            slotTimeUs[userFunc] += ratePerSec * queueSlotUs;
        }
    }
    for (auto& [userFunc, weighted] : slotTimeUs) {
        weighted /= throughput[userFunc];
    }
    auto valueOf = [](const auto& map, const std::string& key) {
        auto it = map.find(key);
        return it == map.end() ? 0.0 : it->second;
    };

    // Chained requests set off per second along each edge to a child with
    // several callers, over the whole cluster.
    std::unordered_map<std::string, double> edgeRate;
    if (!snapshot.dag->sharedChildOps.empty()) {
        for (const auto& [ip, workerStats] : snapshot.stats) {
            for (const auto& [edge, rate] : workerStats.fluxedgeratepersec()) {
                edgeRate[edge] += rate;
            }
        }
    }

    // Executor time a request of u brings to the worker it runs on (eq.
    // chain-work): its own, and that of the children it sets off there. A
    // request of u sets off alpha(u, v) of v: throughput(v) / throughput(u)
    // when u is v's only caller, else what the edge carried over
    // throughput(u).
    std::unordered_map<std::string, double> localWorkUs;
    std::unordered_set<std::string> visiting;
    std::function<double(const std::string&)> localWorkOf =
      [&](const std::string& userFunc) -> double {
        auto doneIt = localWorkUs.find(userFunc);
        if (doneIt != localWorkUs.end()) {
            return doneIt->second;
        }
        if (!visiting.insert(userFunc).second) {
            // A cycle in the DAG: count the way round once.
            return 0;
        }
        double workUs = valueOf(slotTimeUs, userFunc);
        double callerRate = valueOf(throughput, userFunc);
        auto childrenIt = children.find(userFunc);
        if (callerRate > 0 && childrenIt != children.end()) {
            for (const auto& child : childrenIt->second) {
                double childRate =
                  snapshot.dag->sharedChildOps.contains(child)
                    ? valueOf(edgeRate, fluxEdgeKey(userFunc, child))
                    : valueOf(throughput, child);
                workUs += childRate / callerRate * localWorkOf(child);
            }
        }
        visiting.erase(userFunc);
        localWorkUs[userFunc] = workUs;
        return workUs;
    };
    for (const auto& [userFunc, ignored] : children) {
        double downstreamUs =
          localWorkOf(userFunc) - valueOf(slotTimeUs, userFunc);
        if (downstreamUs > 0) {
            snapshot.downstreamWorkUs[userFunc] = downstreamUs;
        }
    }
}

std::shared_ptr<const StateAwareScheduler::FluxClusterSnapshot>
StateAwareScheduler::getClusterSnapshot()
{
    faabric::util::SharedLock lock(clusterWorkerStatsMx);
    return clusterSnapshot;
}

bool StateAwareScheduler::isLatestSnapshot(const FluxClusterSnapshot* snapshot)
{
    faabric::util::SharedLock lock(clusterWorkerStatsMx);
    return clusterSnapshot.get() == snapshot;
}

std::shared_ptr<const std::map<std::string, faabric::WorkerStats>>
StateAwareScheduler::getClusterWorkerStats()
{
    auto snapshot = getClusterSnapshot();
    // Shares the snapshot's ownership: the map lives as long as anyone
    // holds it.
    return { snapshot, &snapshot->stats };
}

std::map<std::string, faabric::FluxOffloadPlan>
StateAwareScheduler::planFluxOffload(const FluxClusterSnapshot& snapshot,
                                     double horizonUs)
{
    const auto& stats = snapshot.stats;
    double scale = fluxInputRateScale();
    // Rebalancing moves units of state; stateless requests, new and queued
    // alike, are routed by the workers holding them, to their spares. Which
    // units a worker moves is not known here -- that depends on what is
    // queued when it rebalances -- only how much: the advice gives out room,
    // and each worker places what it holds by the placement rule for its
    // operator (pickAdvisedTargetFlux).
    struct Worker
    {
        std::string ip;
        // Below zero, short by its state excess, which units cover; above,
        // its room over the round, which they may take; zero if neither.
        double roomUs;
        size_t index;
        // Its room over the round as its whole load counts it -- below zero
        // when behind -- for the order workers claim spares in.
        double loadRoomUs;
    };
    std::vector<Worker> workers;
    std::map<std::string, double> roomUs;
    std::map<std::string, double> capacityOf;
    // A worker is congested by its state excess (excessWorkUsFlux over its
    // stateful work): what is queued for its units and what they will be
    // sent over the round, past its capacity over the round -- at least
    // what is queued for them if it was busy. Congested, it is short by it,
    // takes nothing, and is covered to shed it with units (rebalanceFlux
    // reckons the same). Otherwise its room is its capacity less its whole
    // demand over the round, none if it was busy. Routing goes by its rooms
    // without that.
    for (const auto& [ip, workerStats] : stats) {
        double capacityUs = capacitySlotsFlux(workerStats) * horizonUs;
        capacityOf[ip] = capacityUs;
        double demandUs = demandWorkUsFlux(workerStats, horizonUs, scale);
        double queuedUs = workerStats.queuedchainworkus();
        double pinnedUs = demandUs - queuedUs;
        double statefulUs =
          queuedUs -
          std::clamp(workerStats.queuedstatelessworkus(), 0.0, queuedUs);
        bool busy = workerStats.fluxbusy();
        double stateExcessUs =
          excessWorkUsFlux(statefulUs + pinnedUs, capacityUs, statefulUs, busy);
        double loadRoomUs =
          -excessWorkUsFlux(demandUs, capacityUs, queuedUs, busy);
        double planRoomUs =
          stateExcessUs > 0 ? -stateExcessUs : std::max(0.0, loadRoomUs);
        workers.push_back({ ip, planRoomUs, workers.size(), loadRoomUs });
        roomUs[ip] = capacityUs - demandUs;
    }
    std::map<std::string, faabric::FluxOffloadPlan> plans;
    if (workers.empty()) {
        std::lock_guard<std::mutex> lock(fluxOffloadMx);
        fluxKnownRoomUs.clear();
        fluxCapacityUs.clear();
        fluxCapacityGen++;
        return plans;
    }
    // Most short first: the congested ones by excess, then the others, least
    // room first -- the likeliest to send pick first.
    std::stable_sort(workers.begin(),
                     workers.end(),
                     [](const auto& a, const auto& b) {
                         return a.roomUs < b.roomUs;
                     });

    // Only workers with room take anything, and what the congested claim of
    // it to cover their excess is theirs: the room left. If the cluster's
    // room cannot cover all the excess, every worker's is scaled down alike,
    // so that each gets some.
    std::map<std::string, double> leftUs;
    double totalRoomUs = 0;
    double totalShortUs = 0;
    for (const auto& worker : workers) {
        if (worker.roomUs > 0) {
            leftUs[worker.ip] = worker.roomUs;
            totalRoomUs += worker.roomUs;
        } else {
            totalShortUs -= worker.roomUs;
        }
    }
    // Ablated rebalancing moves nothing, nor does state placed statically,
    // so there is nothing to cover.
    double coverScale = 1.0;
    if (fluxDisabled(kFluxDisableRebalance) || fluxStatePinned()) {
        coverScale = 0.0;
    } else if (totalShortUs > totalRoomUs) {
        coverScale = totalRoomUs / totalShortUs;
    }

    int spares = fluxSpareTargets.load(std::memory_order_relaxed);
    size_t n = workers.size();
    struct Candidate
    {
        const Worker* target;
        // Ties go round from the source, so that workers alike in every
        // other respect do not all pick the same one.
        size_t turn;
    };
    // How many workers claimed each target as a spare: those that route
    // there. Claims to cover do not count -- routing does not use them, and
    // what each takes of a target's room is its own.
    std::map<std::string, int> claims;
    // Per worker: what it claimed, to cover or as a spare, and every target
    // it may use.
    std::vector<std::set<std::string>> claimedBy(n);
    std::vector<std::vector<Candidate>> candidatesOf(n);
    for (size_t s = 0; s < n; s++) {
        const Worker& source = workers[s];
        for (const auto& target : workers) {
            if (target.ip == source.ip || target.roomUs <= 0) {
                continue;
            }
            candidatesOf[s].push_back(
              { &target, (target.index + n - source.index) % n });
        }
    }
    // Room left first. To cover, most room left: the excess is covered by
    // as few targets as can take it, so that the backlog, and any state
    // moving with it, spreads over few workers. For spares (and the rest),
    // fewer spare claims, then most room left. Ties round from the source.
    auto orderBy = [&](bool spare) {
        auto keyOf = [&, spare](const Candidate& c) {
            const std::string& ip = c.target->ip;
            int claimed = 0;
            if (spare) {
                auto claimIt = claims.find(ip);
                claimed = claimIt == claims.end() ? 0 : claimIt->second;
            }
            auto leftIt = leftUs.find(ip);
            double left = leftIt == leftUs.end() ? 0 : leftIt->second;
            return std::make_tuple(left > 0, -claimed, left);
        };
        return [keyOf](const Candidate& a, const Candidate& b) {
            auto keyA = keyOf(a);
            auto keyB = keyOf(b);
            if (keyA != keyB) {
                return keyA > keyB;
            }
            return a.turn < b.turn;
        };
    };
    auto coverOrder = orderBy(false);
    auto spareOrder = orderBy(true);

    // Cover: the congested, most short first, each until room left covers
    // its excess: what each takes of a target's room is its own, so two may
    // share one.
    std::vector<std::vector<Candidate>> covers(n);
    std::vector<std::map<std::string, double>> takenUs(n);
    for (size_t s = 0; s < n; s++) {
        double needUs = -workers[s].roomUs * coverScale;
        auto pool = candidatesOf[s];
        while (needUs > 0 && !pool.empty()) {
            auto best = std::min_element(pool.begin(), pool.end(), coverOrder);
            const std::string& ip = best->target->ip;
            double& left = leftUs[ip];
            if (left <= 0) {
                // No room left anywhere it could claim.
                break;
            }
            double takeUs = std::min(needUs, left);
            left -= takeUs;
            needUs -= takeUs;
            takenUs[s][ip] = takeUs;
            claimedBy[s].insert(ip);
            covers[s].push_back(*best);
            pool.erase(best);
        }
    }

    // What is taken to cover a congested worker's excess is kept for it:
    // the planner routes inputs by the room left, so that they do not take
    // up what the backlog was given, and so does every worker but the one it
    // was given to.
    {
        std::lock_guard<std::mutex> lock(fluxOffloadMx);
        fluxKnownRoomUs = roomUs;
        for (const auto& [ip, left] : leftUs) {
            fluxKnownRoomUs[ip] = left;
        }
        fluxCapacityUs = std::move(capacityOf);
        fluxCapacityGen++;
    }

    // Spares serve the period after the planned moves, so workers take turns
    // by the room each is left with once they are made, least first: a
    // target's room left after what it was given to cover others' excess,
    // a congested worker's what it was given less its excess -- nothing once
    // covered -- and any other's room as its whole load counts it, short if
    // it is behind with its stateless requests. Ties as before, by room
    // before the moves: the congested by excess first.
    std::vector<double> afterMovesUs(n);
    for (size_t s = 0; s < n; s++) {
        const Worker& worker = workers[s];
        if (worker.roomUs > 0) {
            afterMovesUs[s] = leftUs[worker.ip];
        } else if (worker.roomUs < 0) {
            afterMovesUs[s] = worker.roomUs;
            for (const auto& [ip, us] : takenUs[s]) {
                afterMovesUs[s] += us;
            }
        } else {
            afterMovesUs[s] = std::min(0.0, worker.loadRoomUs);
        }
    }
    std::vector<size_t> spareTurns(n);
    std::iota(spareTurns.begin(), spareTurns.end(), 0);
    std::stable_sort(
      spareTurns.begin(), spareTurns.end(), [&](size_t a, size_t b) {
          return afterMovesUs[a] < afterMovesUs[b];
      });

    // Spares: every worker in turn, one at a time, without taking room, and
    // only where room is left: a worker knows of no room elsewhere. Fewest
    // spare claims first, so that workers route to different ones, then most
    // room left, so that those with least slack get the most room. A
    // congested worker's may be among its cover targets, when one still has
    // the most room left.
    std::vector<std::vector<Candidate>> sparesOf(n);
    std::vector<std::vector<Candidate>> sparePools = candidatesOf;
    for (int round = 0; round < spares; round++) {
        for (size_t s : spareTurns) {
            auto& pool = sparePools[s];
            if (pool.empty()) {
                continue;
            }
            auto best = std::min_element(pool.begin(), pool.end(), spareOrder);
            const std::string& ip = best->target->ip;
            auto leftIt = leftUs.find(ip);
            if (leftIt == leftUs.end() || leftIt->second <= 0) {
                // Room left first: none is left anywhere it could claim.
                pool.clear();
                continue;
            }
            claimedBy[s].insert(ip);
            claims[ip]++;
            sparesOf[s].push_back(*best);
            pool.erase(best);
        }
    }

    // The rest -- every other target with room left -- by the same order
    // over the final claims, which workers break ties by. Those with none
    // left are no use to it.
    for (size_t s = 0; s < n; s++) {
        std::vector<Candidate> rest;
        for (const auto& candidate : candidatesOf[s]) {
            const std::string& ip = candidate.target->ip;
            auto leftIt = leftUs.find(ip);
            if (!claimedBy[s].contains(ip) && leftIt != leftUs.end() &&
                leftIt->second > 0) {
                rest.push_back(candidate);
            }
        }
        std::sort(rest.begin(), rest.end(), spareOrder);

        auto& plan = plans[workers[s].ip];
        plan.set_inputratescale(scale);
        plan.set_covertargets(static_cast<int>(covers[s].size()));
        plan.set_sparetargets(static_cast<int>(sparesOf[s].size()));
        for (const auto* list : { &covers[s], &sparesOf[s], &rest }) {
            for (const auto& candidate : *list) {
                const std::string& ip = candidate.target->ip;
                plan.add_preference(ip);
                auto takenIt = takenUs[s].find(ip);
                double mineUs =
                  takenIt == takenUs[s].end() ? 0 : takenIt->second;
                (*plan.mutable_roomus())[ip] =
                  std::max(0.0, leftUs[ip] + mineUs);
            }
        }
        for (const auto& [ip, us] : takenUs[s]) {
            (*plan.mutable_coverus())[ip] = us;
        }
    }

    for (const auto& [ip, plan] : plans) {
        if (plan.preference_size() > 0) {
            SPDLOG_DEBUG("Flux advises {} to send to {} first ({:.0f} ms "
                         "room; {} covering, {} spare)",
                         ip,
                         plan.preference(0),
                         plan.roomus().at(plan.preference(0)) / 1000,
                         plan.covertargets(),
                         plan.sparetargets());
        }
    }
    return plans;
}

void StateAwareScheduler::planFluxMerges(
  std::map<std::string, faabric::FluxOffloadPlan>& plans)
{
    // State put in place stays there; ablated rebalancing would not move it.
    if (!fluxMergeOn.load(std::memory_order_relaxed) || fluxStatePinned() ||
        fluxDisabled(kFluxDisableRebalance)) {
        return;
    }
    std::deque<std::shared_ptr<const FluxClusterSnapshot>> history;
    double clockUs = 0;
    std::map<std::string, double> advisedAtUs;
    {
        std::lock_guard<std::mutex> lock(fluxHistoryMx);
        history = fluxHistory;
        clockUs = fluxStatsClockUs;
        advisedAtUs = fluxMergeAdvisedAtUs;
    }
    double spanUs = 0;
    for (const auto& round : history) {
        spanUs += round->roundUs;
    }
    // Nothing until the whole window is in: no peak can be ruled out yet.
    if (history.empty() || spanUs < kFluxMergeWindowSec * 1e6) {
        return;
    }
    const auto& now = *history.back();

    auto valueOf = [](const auto& map, const std::string& key) {
        auto it = map.find(key);
        return it == map.end() ? 0.0 : static_cast<double>(it->second);
    };
    // Whether `ip` got through what it had in `round`, and `extraUs` more,
    // within `share` of its capacity.
    auto keepsUp = [&valueOf](const FluxClusterSnapshot& round,
                              const std::string& ip,
                              double extraUs,
                              double share = 1.0) {
        double capacityUs = valueOf(round.capacityUs, ip);
        return round.demandUs.contains(ip) && capacityUs > 0 &&
               valueOf(round.demandUs, ip) + extraUs <= share * capacityUs;
    };
    double maxLoad = fluxMergeMaxLoad.load(std::memory_order_relaxed);

    // Whether `ip` was busy -- its requests waited longer than the
    // admission window (flux_admit_wait_ms) on average -- in any round of
    // the window. Such a worker takes no merge: it has shown it is short
    // already.
    auto busyIn = [](const FluxClusterSnapshot& round, const std::string& ip) {
        auto it = round.stats.find(ip);
        return it != round.stats.end() && it->second.fluxbusy();
    };
    auto busyInWindow = [&history, &busyIn](const std::string& ip) {
        for (const auto& round : history) {
            if (busyIn(*round, ip)) {
                return true;
            }
        }
        return false;
    };

    // Every stateful operator held on more than one worker, with how much of
    // it each holds.
    std::map<std::string, std::vector<std::pair<std::string, int>>> holders;
    for (const auto& [ip, held] : now.heldUnits) {
        for (const auto& [userFunc, units] : held) {
            holders[userFunc].emplace_back(ip, units);
        }
    }
    struct Spread
    {
        std::string userFunc;
        std::vector<std::pair<std::string, int>> holding;
        // Executor time of it, downstream included, off its biggest holder.
        double spreadUs = 0;
    };
    std::vector<Spread> spreads;
    for (auto& [userFunc, holding] : holders) {
        if (holding.size() < 2) {
            continue;
        }
        Spread spread{ userFunc, holding, 0 };
        auto biggest = std::max_element(
          holding.begin(), holding.end(), [](const auto& a, const auto& b) {
              return a.second < b.second;
          });
        for (const auto& [ip, units] : holding) {
            if (ip != biggest->first) {
                spread.spreadUs +=
                  FluxClusterSnapshot::valueIn(now.opChainWorkUs, ip, userFunc);
            }
        }
        spreads.push_back(std::move(spread));
    }
    // The least spread first: the smallest merges are the safest.
    std::sort(spreads.begin(), spreads.end(), [](const auto& a, const auto& b) {
        return a.spreadUs < b.spreadUs;
    });

    // What each worker is given this round to cover others' excess: its
    // load once rebalancing is done, so what a merge may add to on top.
    std::map<std::string, double> coverOn;
    for (const auto& [ip, plan] : plans) {
        for (const auto& [target, us] : plan.coverus()) {
            coverOn[target] += us;
        }
    }
    // Room left after rebalancing in this round.
    auto spareOf = [&](const std::string& ip) {
        return valueOf(now.capacityUs, ip) - valueOf(now.demandUs, ip) -
               valueOf(coverOn, ip);
    };

    std::set<std::string> involved;
    std::vector<std::string> advised;
    for (const auto& spread : spreads) {
        const std::string& userFunc = spread.userFunc;
        // Not again within kFluxMergeSpacingSec of its last merge -- give or
        // take half a round, as rounds come about a second apart -- so this
        // one is planned on holdings taken after that one was carried out.
        auto advisedIt = advisedAtUs.find(userFunc);
        if (advisedIt != advisedAtUs.end() &&
            clockUs - advisedIt->second + now.roundUs / 2 <
              kFluxMergeSpacingSec * 1e6) {
            continue;
        }
        int unitsTotal = 0;
        for (const auto& [ip, units] : spread.holding) {
            unitsTotal += units;
        }

        // Where it could go: where most of it already is, which moves the
        // least state; then the most room left after rebalancing. Only
        // holders with no more of it than the target hand theirs over, so
        // that a holding never goes to a smaller one: the biggest is never
        // carried off, and if it cannot take any, the smaller ones may still
        // come together on one of them.
        auto targets = spread.holding;
        std::sort(
          targets.begin(), targets.end(), [&](const auto& a, const auto& b) {
              if (a.second != b.second) {
                  return a.second > b.second;
              }
              return spareOf(a.first) > spareOf(b.first);
          });

        for (const auto& [target, targetUnits] : targets) {
            double targetCoverUs = valueOf(coverOn, target);
            if (involved.contains(target) ||
                !keepsUp(now, target, targetCoverUs) || busyInWindow(target)) {
                continue;
            }

            // Those that may hand theirs over: holding no more of it than the
            // target, not busy this round -- a busy one sheds
            // (excessWorkUsFlux) and takes no merge advice (rebalanceFlux) --
            // not offloading state excess this round (no cover targets in its
            // plan), and in no other merge this round. The smallest first.
            std::vector<std::pair<std::string, int>> candidates;
            for (const auto& [source, units] : spread.holding) {
                auto planIt = plans.find(source);
                bool offloading =
                  planIt != plans.end() && planIt->second.coverus_size() > 0;
                if (source == target || units > targetUnits ||
                    involved.contains(source) || busyIn(now, source) ||
                    offloading) {
                    continue;
                }
                candidates.emplace_back(source, units);
            }
            std::sort(candidates.begin(),
                      candidates.end(),
                      [&](const auto& a, const auto& b) {
                          return FluxClusterSnapshot::valueIn(
                                   now.opChainWorkUs, a.first, userFunc) <
                                 FluxClusterSnapshot::valueIn(
                                   now.opChainWorkUs, b.first, userFunc);
                      });

            // Take them on one at a time while the target would still have
            // got through all of it, downstream included, and what it covers
            // this round, within fluxMergeMaxLoad of its capacity, in every
            // round of the window: three onto one if it is light, three onto
            // two if only part fits, the rest left for a later round. The share
            // of the operator a set of units carried in an earlier round, when
            // it may have sat elsewhere, is taken as their share of the units
            // it has off the target now.
            int unitsOff = unitsTotal - targetUnits;
            std::vector<std::string> sources;
            int unitsMoving = 0;
            double peakLoad = 0;
            for (const auto& [source, units] : candidates) {
                double fraction =
                  unitsOff > 0
                    ? static_cast<double>(unitsMoving + units) / unitsOff
                    : 1.0;
                bool fits = true;
                double trialPeak = 0;
                for (const auto& round : history) {
                    double offUs = 0;
                    for (const auto& [ip, work] : round->opChainWorkUs) {
                        if (ip != target) {
                            offUs += FluxClusterSnapshot::valueIn(
                              round->opChainWorkUs, ip, userFunc);
                        }
                    }
                    double addedUs = fraction * offUs + targetCoverUs;
                    if (!keepsUp(*round, target, addedUs, maxLoad)) {
                        fits = false;
                        break;
                    }
                    trialPeak =
                      std::max(trialPeak,
                               (valueOf(round->demandUs, target) + addedUs) /
                                 valueOf(round->capacityUs, target));
                }
                if (!fits) {
                    break;
                }
                sources.push_back(source);
                unitsMoving += units;
                peakLoad = trialPeak;
            }
            if (sources.empty()) {
                continue;
            }

            std::ostringstream oss;
            for (const auto& source : sources) {
                (*plans[source].mutable_mergeto())[userFunc] = target;
                involved.insert(source);
                oss << source << " ";
            }
            involved.insert(target);
            advised.push_back(userFunc);
            SPDLOG_INFO("Flux advises merging {} onto {} from {}({} of {} "
                        "holders, peak load {:.2f} over the last {:.0f}s)",
                        userFunc,
                        target,
                        oss.str(),
                        sources.size(),
                        spread.holding.size() - 1,
                        peakLoad,
                        spanUs / 1e6);
            break;
        }
    }

    // Unless a flush has reset the clock since.
    if (!advised.empty()) {
        std::lock_guard<std::mutex> lock(fluxHistoryMx);
        if (fluxStatsClockUs >= clockUs) {
            for (const auto& userFunc : advised) {
                fluxMergeAdvisedAtUs[userFunc] = clockUs;
            }
        }
    }
}

void StateAwareScheduler::setFluxAdvice(FluxAdvice advice,
                                        double inputRateScale)
{
    std::lock_guard<std::mutex> lock(fluxOffloadMx);
    fluxPreference = std::move(advice.preference);
    fluxKnownRoomUs = std::move(advice.roomUs);
    fluxCoverTargets = advice.coverTargets;
    fluxSpareTargetsAdvised = advice.spareTargets;
    fluxCoverLeftUs = std::move(advice.coverUs);
    fluxInputScale.store(inputRateScale > 0 ? inputRateScale : 1.0,
                         std::memory_order_relaxed);
}

StateAwareScheduler::FluxAdvice StateAwareScheduler::getFluxAdvice()
{
    std::lock_guard<std::mutex> lock(fluxOffloadMx);
    FluxAdvice advice;
    advice.preference = fluxPreference;
    for (const auto& ip : fluxPreference) {
        auto it = fluxKnownRoomUs.find(ip);
        advice.roomUs[ip] = it == fluxKnownRoomUs.end() ? 0 : it->second;
    }
    advice.coverTargets = fluxCoverTargets;
    advice.spareTargets = fluxSpareTargetsAdvised;
    advice.coverUs = fluxCoverLeftUs;
    return advice;
}

void StateAwareScheduler::releaseFluxCover()
{
    std::lock_guard<std::mutex> lock(fluxOffloadMx);
    fluxCoverLeftUs.clear();
}

void StateAwareScheduler::drawFluxRoom(const std::string& target, double us)
{
    std::lock_guard<std::mutex> lock(fluxOffloadMx);
    auto it = fluxKnownRoomUs.find(target);
    if (it != fluxKnownRoomUs.end()) {
        it->second = std::max(0.0, it->second - us);
    }
}

double StateAwareScheduler::fluxAdmitRoomLocked(const std::string& ip,
                                                int64_t nowUs)
{
    auto it = fluxAdmit.find(ip);
    if (it == fluxAdmit.end()) {
        return std::numeric_limits<double>::infinity();
    }
    const FluxAdmit& admit = it->second;
    // Its queue drains at its capacity while stateful work bound to arrive
    // keeps coming: the room grows back at its spare slots, up to what the
    // window holds.
    double spare = std::max(0.0, admit.spareSlots);
    double grown =
      admit.roomUs +
      spare * static_cast<double>(std::max<int64_t>(0, nowUs - admit.atUs));
    return std::min(grown, std::max(admit.roomUs, spare * fluxAdmitWaitUs()));
}

void StateAwareScheduler::drawFluxAdmitLocked(const std::string& ip,
                                              double us,
                                              int64_t nowUs)
{
    auto it = fluxAdmit.find(ip);
    if (it == fluxAdmit.end()) {
        return;
    }
    it->second.roomUs = fluxAdmitRoomLocked(ip, nowUs) - us;
    it->second.atUs = nowUs;
}

StateAwareScheduler::FluxAdmit StateAwareScheduler::fluxAdmitNow(
  const std::string& ip)
{
    std::lock_guard<std::mutex> lock(fluxOffloadMx);
    auto it = fluxAdmit.find(ip);
    if (it == fluxAdmit.end()) {
        return {};
    }
    int64_t nowUs = faabric::util::getGlobalClock().epochMicros();
    FluxAdmit admit = it->second;
    admit.roomUs = fluxAdmitRoomLocked(ip, nowUs);
    admit.atUs = nowUs;
    return admit;
}

void StateAwareScheduler::drawFluxAdmit(const std::string& ip, double us)
{
    std::lock_guard<std::mutex> lock(fluxOffloadMx);
    drawFluxAdmitLocked(ip, us, faabric::util::getGlobalClock().epochMicros());
}

void StateAwareScheduler::noteFluxRoom(const std::string& target,
                                       const faabric::FluxRoom& room)
{
    // Kept below zero when over capacity: no one sends where room is short
    // of the work anyway. Not cut for being busy: the room counts all that
    // is queued there already, and a worker sent nothing for a whole round
    // after a burst would only stand idle.
    {
        std::lock_guard<std::mutex> lock(fluxOffloadMx);
        fluxKnownRoomUs[target] = room.roomus();
        if (room.capacityslots() > 0) {
            auto& admit = fluxAdmit[target];
            admit.roomUs = room.admitus();
            admit.spareSlots = room.spareslots();
            admit.capacitySlots = room.capacityslots();
            admit.atUs = faabric::util::getGlobalClock().epochMicros();
        }
    }
    // The target forwarded some of what it was sent: the units it named have
    // moved on, so the next request for them goes straight there.
    for (const auto& move : room.moves()) {
        updateStateHostFlux(fluxUnitKey(move.userfuncpar(), move.shardid()),
                            move.host(),
                            move.epoch());
    }
}

std::string StateAwareScheduler::fluxHomeOf(const std::string& userFunc,
                                            const HostMap& hostMap)
{
    std::string proposed;
    if (!isplanner && hostMap.contains(localHost)) {
        proposed = localHost;
    } else {
        auto statsPtr = getClusterWorkerStats();
        const auto& stats = *statsPtr;
        double leastUs = std::numeric_limits<double>::infinity();
        for (const auto& [ip, host] : hostMap) {
            auto it = stats.find(ip);
            if (it == stats.end()) {
                continue;
            }
            double workUs = queuedWorkUs(stats, it->second);
            if (workUs < leastUs) {
                leastUs = workUs;
                proposed = ip;
            }
        }
        if (proposed.empty()) {
            // No stats yet: any worker will do.
            proposed = hostMap.begin()->first;
        }
    }
    return redis::Redis::getState().claimOrGet(fluxHomeKey(userFunc), proposed);
}

double StateAwareScheduler::clusterSlotTimeUs(
  const std::map<std::string, faabric::WorkerStats>& stats,
  const std::string& queueKey)
{
    double sum = 0;
    int n = 0;
    for (const auto& [ip, workerStats] : stats) {
        const auto& slotTimes = workerStats.paridxslottimeus();
        auto it = slotTimes.find(queueKey);
        if (it != slotTimes.end() && it->second > 0) {
            sum += it->second;
            n++;
        }
    }
    return n == 0 ? 0 : sum / n;
}

double StateAwareScheduler::remoteWaitUsFlux(
  const std::map<std::string, faabric::WorkerStats>& stats,
  const std::string& ip,
  const std::string& queueKey,
  double slotTimeUs,
  int assignedSinceStats)
{
    auto hostIt = stats.find(ip);
    if (hostIt == stats.end()) {
        // That host did not report in the last round, so we know nothing
        // about it. An unknown host is not evidence of an idle one.
        return std::numeric_limits<double>::infinity();
    }
    const auto& workerStats = hostIt->second;

    auto countIn = [&queueKey](const auto& counts) -> int {
        auto it = counts.find(queueKey);
        return it == counts.end() ? 0 : static_cast<int>(it->second);
    };
    int queued = countIn(workerStats.instancequeuenum()) + assignedSinceStats;
    int running = countIn(workerStats.paridxrunning());

    // As many batches of the paridx as can run there at once: its cap, or
    // fewer if the worker has fewer executor slots free (plus those it
    // already runs).
    int slots = workerStats.workerslots() > 0
                  ? static_cast<int>(std::floor(capacitySlotsFlux(workerStats)))
                  : 0;
    int cap = workerStats.paridxcap();
    // Held executors as the capacity counts them, averaged over time.
    // executorsNum is sampled when executors start, which reads several
    // times too many on a busy worker.
    int freeSlots =
      slots > 0 ? slots - static_cast<int>(
                            std::ceil(workerStats.fluxoccupiedexecutors()))
                : 0;
    int parallel = running + std::max(0, freeSlots);
    if (cap > 0) {
        parallel = std::min(parallel, cap);
    }
    parallel = std::max(parallel, 1);

    return queued * slotTimeUs / parallel;
}

std::string StateAwareScheduler::scheduleStatelessMessageFlux(
  std::string& userFunc,
  const HostMap& hostMap,
  const std::unique_ptr<Message>& msg,
  const FluxOpRoute* route)
{
    msg->set_messagetype(0);

    if (hostMap.empty()) {
        SPDLOG_ERROR("Host map is empty, cannot schedule {}", userFunc);
        throw std::runtime_error("Host map is empty");
    }

    // Stateless operators queue under parallelism index 0.
    const std::string queueKey = userFunc + "_0";

    // ---- Worker: keep it here unless this worker is short and advised ----
    if (!isplanner) {
        if (!fluxLocalLoad) {
            std::lock_guard<std::mutex> lock(fluxAssignedMx);
            fluxKeptThisPass[queueKey]++;
            return localHost;
        }

        // Its executor time here, with that of the stateless requests it
        // sets off, which will run here too.
        auto snapshot = getClusterSnapshot();
        FluxLocalLoad local = fluxLocalLoad(queueKey);
        double slotTimeUs = local.slotTimeUs > 0
                              ? local.slotTimeUs
                              : snapshot->slotTimeOf(queueKey);
        double workUs =
          slotTimeUs > 0 ? slotTimeUs + snapshot->downstreamOf(userFunc) : 0;

        // What this worker has to get through, read once per routing pass --
        // outside the lock, as it reads the scheduler's queues.
        std::unique_lock<std::mutex> assignedLock(fluxAssignedMx);
        if (!fluxPassWork && fluxLocalWork) {
            assignedLock.unlock();
            FluxLocalWork passWork = fluxLocalWork();
            assignedLock.lock();
            if (!fluxPassWork) {
                fluxPassWork = passWork;
            }
        }

        // It stays if a run slot is free -- it starts at once -- or if this
        // worker would still start it, with all it has and means to run
        // here (its demand) and everything this pass kept, within the
        // admission window. Only a worker that would keep it waiting longer
        // sends work on.
        {
            int& kept = fluxKeptThisPass[queueKey];
            bool slotFree = local.queued + kept < local.freeRequests;
            bool keepsUp =
              fluxPassWork.has_value() &&
              fluxPassWork->demandUs + fluxKeptWorkThisPass + workUs <=
                fluxPassWork->capacityUs;
            if (slotFree || keepsUp || workUs <= 0) {
                kept++;
                fluxKeptWorkThisPass += workUs;
                return localHost;
            }
        }

        // Short: to an advised target that would start it within the
        // admission window, with room for it over the round, as last known
        // (pickAdvisedTargetFlux): its spares, then the rest, each by the
        // placement rule for this operator, what this worker sent where this
        // round included -- so its requests go to as few others as they
        // must. If none would start it in time, to the one of them that
        // would start it soonest (fluxClearUs), with room for it over the
        // round, if sooner than here; else it waits here. Never to the
        // targets claimed to cover its excess: those take the backlog
        // rebalancing moves, and every worker, congested or not, routes
        // alike. Picked and drawn in one go, so two requests cannot both
        // spend the same room; the target's reply to the send then says how
        // much it really has left. Still under fluxAssignedMx, so that what
        // this worker sent where is read in place; fluxOffloadMx only ever
        // nests inside it.
        bool affinity = !fluxDisabled(kFluxDisableAffinity);
        std::string target;
        int tier = -1;
        {
            std::lock_guard<std::mutex> lock(fluxOffloadMx);
            int64_t nowUs = faabric::util::getGlobalClock().epochMicros();
            // Its room over the round, never what was given to cover this
            // worker's excess and not moved yet: that is for its backlog.
            auto periodRoomOf = [&](const std::string& ip) {
                if (ip == localHost || !hostMap.contains(ip)) {
                    return 0.0;
                }
                auto it = fluxKnownRoomUs.find(ip);
                double us = it == fluxKnownRoomUs.end() ? 0.0 : it->second;
                auto coverIt = fluxCoverLeftUs.find(ip);
                if (coverIt != fluxCoverLeftUs.end()) {
                    us -= coverIt->second;
                }
                return us;
            };
            // And no more than the target starts within the admission
            // window.
            auto roomOf = [&](const std::string& ip, int tier) {
                (void)tier;
                return std::min(periodRoomOf(ip),
                                fluxAdmitRoomLocked(ip, nowUs));
            };
            auto presenceOf = [&](const std::string& ip) {
                int sent = 0;
                auto targetIt = fluxAssignedSinceStats.find(ip);
                if (targetIt != fluxAssignedSinceStats.end()) {
                    auto it = targetIt->second.find(queueKey);
                    if (it != targetIt->second.end()) {
                        sent = it->second;
                    }
                }
                return snapshot->presenceOf(ip, userFunc) + sent;
            };
            auto warmOf = [&](const std::string& ip) {
                return snapshot->runs(ip, userFunc);
            };
            target = pickAdvisedTargetFlux(fluxPreference,
                                           fluxCoverTargets,
                                           fluxSpareTargetsAdvised,
                                           /*cover=*/false,
                                           workUs,
                                           affinity,
                                           roomOf,
                                           presenceOf,
                                           warmOf,
                                           &tier);
            if (target.empty() && fluxPassWork.has_value()) {
                // None starts it in time: where it starts soonest, if
                // sooner than here -- everything this pass kept here
                // counted.
                double tauUs = fluxAdmitWaitUs();
                double soonestUs =
                  fluxClearUs(fluxPassWork->queuedUs + fluxKeptWorkThisPass,
                              fluxPassWork->spareSlots,
                              workUs);
                size_t coverEnd =
                  std::min(fluxPreference.size(),
                           static_cast<size_t>(std::max(0, fluxCoverTargets)));
                size_t spareEnd =
                  std::min(fluxPreference.size(),
                           coverEnd + static_cast<size_t>(
                                        std::max(0, fluxSpareTargetsAdvised)));
                for (size_t i = coverEnd; i < fluxPreference.size(); i++) {
                    const std::string& ip = fluxPreference[i];
                    auto admitIt = fluxAdmit.find(ip);
                    if (admitIt == fluxAdmit.end() ||
                        periodRoomOf(ip) < workUs) {
                        continue;
                    }
                    double clearUs = fluxClearUs(admitIt->second,
                                                 fluxAdmitRoomLocked(ip, nowUs),
                                                 tauUs,
                                                 workUs);
                    if (clearUs < soonestUs) {
                        soonestUs = clearUs;
                        target = ip;
                        tier = i < spareEnd ? 1 : 2;
                    }
                }
            }
            if (!target.empty()) {
                double& roomUs = fluxKnownRoomUs[target];
                roomUs = std::max(0.0, roomUs - workUs);
                drawFluxAdmitLocked(target, workUs, nowUs);
            }
        }
        (target.empty() ? fluxRoutedHeld
                        : (tier == 2 ? fluxRoutedRest : fluxRoutedSpare))
          .fetch_add(1, std::memory_order_relaxed);

        if (target.empty()) {
            // Nowhere advised to go: it waits here.
            fluxKeptThisPass[queueKey]++;
            fluxKeptWorkThisPass += workUs;
            return localHost;
        }
        SPDLOG_TRACE("Flux offloads {} to {} as advised", userFunc, target);
        fluxAssignedSinceStats[target][queueKey]++;
        return target;
    }

    // ---- Planner: where the operator already runs, until it is full ----
    //
    // What does not change from one input to the next -- the cluster view,
    // and each host's capacity as of the last advice -- is looked up once per
    // pass for the operator (`route`), and again only once either changes.
    FluxOpRoute ownRoute;
    const FluxOpRoute& cache = route != nullptr ? *route : ownRoute;
    if (cache.snapshot == nullptr || cache.hostMap != &hostMap ||
        !isLatestSnapshot(cache.snapshot.get())) {
        cache.snapshot = getClusterSnapshot();
        cache.hostMap = &hostMap;
        cache.slotTimeUs = cache.snapshot->slotTimeOf(queueKey);
        // Its executor time, with that of the stateless requests it sets
        // off, which run where it runs.
        cache.workUs =
          cache.slotTimeUs > 0
            ? cache.slotTimeUs + cache.snapshot->downstreamOf(userFunc)
            : 0;
        cache.hostsBuilt = false;
    }
    const FluxClusterSnapshot& snapshot = *cache.snapshot;
    const auto& stats = snapshot.stats;
    // No cluster view yet: at startup, or just after a flush, before a stats
    // round. Each operator's inputs go to one host, operators dealt round
    // robin.
    if (stats.empty()) {
        std::lock_guard<std::mutex> lock(fluxAssignedMx);
        auto it = fluxStartupHost.find(userFunc);
        if (it == fluxStartupHost.end() || !hostMap.contains(it->second)) {
            std::string host = faabric::util::getNthKey(
              hostMap, fluxStartupHost.size() % hostMap.size());
            it = fluxStartupHost.insert_or_assign(userFunc, host).first;
        }
        return it->second;
    }

    // Not measured yet, so no telling how much room it takes: where it
    // starts soonest.
    if (cache.slotTimeUs <= 0) {
        return scheduleStatelessByWaitFlux(userFunc, hostMap, snapshot);
    }
    // Ablated affinity goes by room alone: the host with the most.
    bool affinity = !fluxDisabled(kFluxDisableAffinity);
    double workUs = cache.workUs;

    // Each host's room as last known, twice over: over the period -- its
    // capacity less its demand, room given to cover a worker's excess
    // counting as load -- and for routing, over the admission window tau --
    // its spare slots over tau less what is queued there, grown back since
    // last heard (fluxAdmitRoomLocked). Both are as of the stats round, then
    // taken down by what this planner sends it and replaced by the host's
    // reply to each send -- which also counts what other workers have sent
    // it meanwhile.
    //
    // The input goes to the first host with room for it in both: the one
    // with most of the operator there, then one with warm executors for it,
    // then the one with the most room for routing. An operator thus fills
    // one host -- up to tau of queueing, not a whole period of it -- before
    // it spills onto the next. Only if no host has room does it go to the
    // one where it would start soonest (fluxClearUs): it has waited here
    // already and has nowhere else to stay. With no host to get through
    // anything more, the one least loaded for its capacity,
    // rho = D / C~ = 1 - room / C~, by whichever of the two rooms is the
    // tighter.
    //
    // Picked and drawn in one go, under fluxAssignedMx and, nested in it,
    // fluxOffloadMx.
    std::unique_lock<std::mutex> assignedLock(fluxAssignedMx);
    std::unique_lock<std::mutex> roomLock(fluxOffloadMx);
    if (!cache.hostsBuilt || cache.capacityGen != fluxCapacityGen) {
        cache.hosts.clear();
        cache.hosts.reserve(hostMap.size());
        for (const auto& [ip, host] : hostMap) {
            if (!stats.contains(ip)) {
                // Did not report: nothing to say it has room.
                continue;
            }
            auto capacityIt = fluxCapacityUs.find(ip);
            cache.hosts.push_back({ &ip,
                                    snapshot.presenceOf(ip, userFunc),
                                    snapshot.runs(ip, userFunc),
                                    capacityIt == fluxCapacityUs.end()
                                      ? 0.0
                                      : capacityIt->second });
        }
        cache.capacityGen = fluxCapacityGen;
        cache.hostsBuilt = true;
    }

    const std::string* chosen = nullptr;
    std::tuple<int, bool, double> chosenKey{ 0, false, 0 };
    const std::string* leastLoaded = nullptr;
    double leastRho = std::numeric_limits<double>::infinity();
    const std::string* soonest = nullptr;
    double soonestUs = std::numeric_limits<double>::infinity();
    int64_t nowUs = faabric::util::getGlobalClock().epochMicros();
    double tauUs = fluxAdmitWaitUs();
    for (const auto& host : cache.hosts) {
        const std::string& ip = *host.ip;
        auto roomIt = fluxKnownRoomUs.find(ip);
        if (roomIt == fluxKnownRoomUs.end()) {
            continue;
        }
        double hostRoomUs = roomIt->second;
        double admitUs = fluxAdmitRoomLocked(ip, nowUs);
        double rho = host.capacityUs > 0
                       ? 1.0 - hostRoomUs / host.capacityUs
                       : std::numeric_limits<double>::infinity();
        auto admitIt = fluxAdmit.find(ip);
        if (admitIt != fluxAdmit.end() && admitIt->second.capacitySlots > 0) {
            rho = std::max(
              rho, 1.0 - admitUs / (admitIt->second.capacitySlots * tauUs));
        }
        if (leastLoaded == nullptr || rho < leastRho) {
            leastRho = rho;
            leastLoaded = &ip;
        }
        if (admitIt != fluxAdmit.end()) {
            double clearUs =
              fluxClearUs(admitIt->second, admitUs, tauUs, workUs);
            if (clearUs < soonestUs) {
                soonestUs = clearUs;
                soonest = &ip;
            }
        }
        if (hostRoomUs < workUs || admitUs < workUs) {
            continue;
        }

        // How much of the operator is there already -- what this round
        // routed there included, which the snapshot does not show yet --
        // then warm executors, then room for routing: the order the workers
        // place by too.
        std::tuple<int, bool, double> key{ 0, false, admitUs };
        if (affinity) {
            int routedHere = 0;
            auto assignedIt = fluxAssignedSinceStats.find(ip);
            if (assignedIt != fluxAssignedSinceStats.end()) {
                auto it = assignedIt->second.find(queueKey);
                if (it != assignedIt->second.end()) {
                    routedHere = it->second;
                }
            }
            key = { host.presence + routedHere, host.warm, admitUs };
        }
        if (chosen == nullptr || key > chosenKey) {
            chosen = &ip;
            chosenKey = key;
        }
    }

    if (chosen == nullptr) {
        chosen = soonest != nullptr ? soonest : leastLoaded;
    }
    if (chosen == nullptr) {
        // Nobody reported: spread round robin.
        roomLock.unlock();
        assignedLock.unlock();
        auto counter = getNextCounter(userFunc);
        return faabric::util::getNthKey(hostMap, counter % hostMap.size());
    }
    fluxAssignedSinceStats[*chosen][queueKey]++;
    fluxKnownRoomUs[*chosen] -= workUs;
    drawFluxAdmitLocked(*chosen, workUs, nowUs);
    return *chosen;
}

std::string StateAwareScheduler::scheduleStatelessByWaitFlux(
  const std::string& userFunc,
  const HostMap& hostMap,
  const FluxClusterSnapshot& snapshot)
{
    // Where it starts soonest: by executor time if measured, else by queue
    // length -- an operator nobody has measured yet takes no telling how
    // much room. Among hosts about as good, the one with most of the operator
    // there, then one already running it, unless affinity is ablated, and
    // then the one where it starts soonest.
    const std::string queueKey = userFunc + "_0";
    const auto& stats = snapshot.stats;
    double slotTimeUs = snapshot.slotTimeOf(queueKey);
    double unitUs = slotTimeUs > 0 ? slotTimeUs : 1;
    bool affinity = !fluxDisabled(kFluxDisableAffinity);

    std::vector<std::pair<const std::string*, double>> waits;
    waits.reserve(hostMap.size());
    double bestWaitUs = std::numeric_limits<double>::infinity();
    std::lock_guard<std::mutex> lock(fluxAssignedMx);
    for (const auto& [ip, host] : hostMap) {
        int assigned = 0;
        auto assignedIt = fluxAssignedSinceStats.find(ip);
        if (assignedIt != fluxAssignedSinceStats.end()) {
            auto it = assignedIt->second.find(queueKey);
            if (it != assignedIt->second.end()) {
                assigned = it->second;
            }
        }
        double waitUs = remoteWaitUsFlux(stats, ip, queueKey, unitUs, assigned);
        waits.emplace_back(&ip, waitUs);
        bestWaitUs = std::min(bestWaitUs, waitUs);
    }

    if (std::isinf(bestWaitUs)) {
        // Nobody reported: spread round robin.
        auto counter = getNextCounter(userFunc);
        return faabric::util::getNthKey(hostMap, counter % hostMap.size());
    }

    const std::string* chosen = nullptr;
    std::tuple<int, bool, double> chosenKey{ 0, false, 0 };
    for (const auto& [ip, waitUs] : waits) {
        if (waitUs > bestWaitUs + unitUs) {
            continue;
        }
        std::tuple<int, bool, double> key{
            affinity ? snapshot.presenceOf(*ip, userFunc) : 0,
            affinity && snapshot.runs(*ip, userFunc),
            -waitUs
        };
        if (chosen == nullptr || key > chosenKey) {
            chosen = ip;
            chosenKey = key;
        }
    }

    fluxAssignedSinceStats[*chosen][queueKey]++;
    return *chosen;
}

std::shared_ptr<Node> StateAwareScheduler::lookupNode(
  const std::string& userFunc)
{
    faabric::util::SharedLock lock(scheduleMx);
    if (!application) {
        return nullptr;
    }
    const auto& nodes = application->getNodes();
    auto it = nodes.find(userFunc);
    return it == nodes.end() ? nullptr : it->second;
}

std::shared_ptr<faabric::util::ConsistentHashRing>
StateAwareScheduler::getFluxHashRing(const std::string& userFunction,
                                     int shards)
{
    {
        faabric::util::SharedLock lock(scheduleMx);
        auto ringIt = stateHashRing.find(userFunction);
        auto shardsIt = fluxRingShards.find(userFunction);
        if (ringIt != stateHashRing.end() && shardsIt != fluxRingShards.end() &&
            shardsIt->second == shards) {
            return ringIt->second;
        }
    }

    faabric::util::FullLock lock(scheduleMx);
    // Another thread may have built it while we were unlocked. The ring is a
    // pure function of the shard count, so either copy routes identically.
    auto ringIt = stateHashRing.find(userFunction);
    auto shardsIt = fluxRingShards.find(userFunction);
    if (ringIt != stateHashRing.end() && shardsIt != fluxRingShards.end() &&
        shardsIt->second == shards) {
        return ringIt->second;
    }

    SPDLOG_INFO(
      "Flux builds hash ring for {} over {} shards", userFunction, shards);
    auto ring = std::make_shared<faabric::util::ConsistentHashRing>(shards);
    stateHashRing[userFunction] = ring;
    fluxRingShards[userFunction] = shards;
    return ring;
}

HashAndParallelismInfo StateAwareScheduler::getHashAndParallelismIndexFlux(
  const std::string& userFunction,
  const Node& node,
  const faabric::Message& msg,
  const FluxOpRoute* route)
{
    // Non-partitioned stateful: no key to hash, so shuffle across the
    // operator's paridx and let the caller resolve that paridx's owner.
    if (!fluxIsPartitioned(node)) {
        int parallelism = fluxParallelism(node);
        auto localCounter =
          route != nullptr && route->counter != nullptr
            ? route->counter->fetch_add(1u, std::memory_order_relaxed)
            : getNextCounter(userFunction);
        return { 1, 0, static_cast<int>(localCounter % parallelism) };
    }

    // Partitioned: always paridx 0. The key picks the shard within it, and
    // the caller resolves that shard's owner.
    std::shared_ptr<faabric::util::ConsistentHashRing> ring;
    if (route != nullptr && route->ring != nullptr) {
        ring = route->ring;
    } else {
        int shards = fluxPartitionShards > 0 ? fluxPartitionShards : 1;
        ring = getFluxHashRing(userFunction, shards);
    }

    // Read the key where it lies in the input: only it is needed.
    auto key =
      faabric::util::findInSerializedMap(msg.inputdata(), node.partitionBy);
    if (!key.has_value()) {
        // Hash the empty key rather than shuffling: a shuffled message would
        // land on a shard that does not hold its state. Keyless messages all
        // converge on one shard, which is at least consistent.
        SPDLOG_WARN("Flux: {} has no partition key {} in its input",
                    userFunction,
                    node.partitionBy);
    }
    std::string_view keyData = key.value_or(std::string_view());

    auto [hash, shardIdx] = ring->getHashAndNode(keyData);

    SPDLOG_TRACE(
      "Flux routes {} key {} to shard {}", userFunction, keyData, shardIdx);

    return { 2, hash, 0, shardIdx };
}

const StateAwareScheduler::FluxOpRoute& StateAwareScheduler::fluxOpRoute(
  const std::string& userFunc,
  const HostMap& hostMap,
  FluxOpRoutes& routes)
{
    auto it = routes.find(userFunc);
    if (it != routes.end()) {
        return it->second;
    }

    FluxOpRoute route;
    route.node = lookupNode(userFunc);
    if (route.node != nullptr && route.node->type != NodeType::STATELESS) {
        // Place the operator's whole unit set the first time any of it is
        // routed to.
        initOperatorStateFlux(userFunc, *route.node, hostMap);
        if (fluxIsPartitioned(*route.node)) {
            int shards = fluxPartitionShards > 0 ? fluxPartitionShards : 1;
            route.ring = getFluxHashRing(userFunc, shards);
        } else {
            route.counter = counterOf(userFunc);
        }
    }
    return routes.emplace(userFunc, std::move(route)).first->second;
}

HashAndParallelismInfo StateAwareScheduler::getHashAndParallelismIndex(
  const std::string& userFunction,
  const faabric::Message& msg)
{
    // ModeFlux registers no per-operator state, so the maps consulted below
    // are empty: read the shard count and the partition key off the DAG
    // instead. NB - `functionParallelism[userFunction]` in the shuffle branch
    // below would otherwise default-construct to 0 and divide by zero.
    if (scheduleMode == ModeFlux) {
        auto node = lookupNode(userFunction);
        if (node == nullptr) {
            SPDLOG_ERROR("Flux: no DAG node for stateful operator {}",
                         userFunction);
            throw std::runtime_error("No DAG node for " + userFunction);
        }
        return getHashAndParallelismIndexFlux(userFunction, *node, msg);
    }

    faabric::util::FullLock lock(scheduleMx);

    // For the partitioned stateful. Using key-partitioning.
    if (statePartitionBy.find(userFunction) != statePartitionBy.end()) {
        // get the input KEY.
        std::string inputString = msg.inputdata();
        std::vector<uint8_t> inputVec(inputString.begin(), inputString.end());
        size_t index = 0;
        std::map<std::string, std::string> inputData =
          faabric::util::deserializeMap(inputVec, index);
        std::string keyData = inputData[statePartitionBy[userFunction]];
        SPDLOG_TRACE("UserFunction {}'s input data: {}", userFunction, keyData);
        // If the HashRing is not initialized, throw error.
        if (stateHashRing.find(userFunction) == stateHashRing.end()) {
            SPDLOG_ERROR("HashRing for {} is not initialized", userFunction);
            throw std::runtime_error("HashRing for " + userFunction +
                                     " is not initialized");
        }
        // Hashing the keyData and set the partition index.
        std::vector<uint8_t> keyDataVec = faabric::util::stringToBytes(keyData);
        auto hashAndNode =
          stateHashRing[userFunction]->getHashAndNode(keyDataVec);
        std::size_t hash = hashAndNode.first;
        int parallelismIdx = hashAndNode.second;
        getNextCounter(userFunction);
        SPDLOG_TRACE("UserFunction {}'s hash {} and parallelismIdx {}",
                     userFunction,
                     hash,
                     parallelismIdx);
        return { 2, hash, parallelismIdx };
    }
    // Otherwise, use shuffle data-partitioning.
    auto localCounter = getNextCounter(userFunction);
    return {
        1, 0, static_cast<int>(localCounter % functionParallelism[userFunction])
    };
}

std::string StateAwareScheduler::scheduleStatefulMessage(
  const HostMap& hostMap,
  std::string& userFunc,
  const std::unique_ptr<Message>& msg)
{
    // ModeFaaSPR, worker: a shuffled request stays on a paridx held here
    // while its instances here have capacity left.
    if (scheduleMode == ModeFaaSPR && !isplanner) {
        int localIdx = faasprLocalParidx(userFunc);
        if (localIdx >= 0) {
            msg->set_messagetype(1);
            msg->set_hash(0);
            msg->set_parallelismid(localIdx);
            return localHost;
        }
    }

    auto parallelismInfo = getHashAndParallelismIndex(userFunc, *msg);
    std::string userFuncPar =
      userFunc + "_" + std::to_string(parallelismInfo.parallelismIdx);
    std::string host = resolveStateHost(userFuncPar, hostMap);
    // Register the parallelismIdx to it.
    // If Scheduling failed, the next scheduling will overwrite it.
    msg->set_messagetype(parallelismInfo.messageType);
    msg->set_hash(parallelismInfo.hash);
    msg->set_parallelismid(parallelismInfo.parallelismIdx);
    return host;
}

std::string StateAwareScheduler::scheduleMessageFlux(
  const HostMap& hostMap,
  std::string& userFunc,
  const std::unique_ptr<Message>& msg)
{
    FluxOpRoutes routes;
    return scheduleMessageFlux(hostMap, userFunc, msg, routes);
}

std::string StateAwareScheduler::scheduleMessageFlux(
  const HostMap& hostMap,
  std::string& userFunc,
  const std::unique_ptr<Message>& msg,
  FluxOpRoutes& routes)
{
    // Plain Pheromone routes everything its own way; with Flux's state, only
    // what is not stateful.
    if (pheromone && !pheromoneLocalState) {
        return scheduleMessagePheromone(hostMap, userFunc, msg, routes);
    }

    // Stateful of either kind: the placement is the state's placement. The
    // operator's whole unit set is placed the first time any of it is routed
    // to (fluxOpRoute), then this message's unit is picked -- the shard its
    // key hashes to within paridx 0 for partitioned, a shuffled paridx
    // otherwise -- and that unit's owner read back.
    const FluxOpRoute& route = fluxOpRoute(userFunc, hostMap, routes);

    if (route.node == nullptr) {
        // Not in the DAG at all. Load is the only signal we can trust here,
        // and it is never wrong in the way a made-up shard would be.
        SPDLOG_WARN("Flux: {} is not in the registered DAG, routing by load",
                    userFunc);
        if (pheromone) {
            return scheduleMessagePheromone(hostMap, userFunc, msg, routes);
        }
        return scheduleStatelessMessageFlux(userFunc, hostMap, msg, &route);
    }

    if (route.node->type == NodeType::STATELESS) {
        if (pheromone) {
            return scheduleMessagePheromone(hostMap, userFunc, msg, routes);
        }
        return scheduleStatelessMessageFlux(userFunc, hostMap, msg, &route);
    }

    auto parallelismInfo =
      getHashAndParallelismIndexFlux(userFunc, *route.node, *msg, &route);
    std::string userFuncPar =
      userFunc + "_" + std::to_string(parallelismInfo.parallelismIdx);
    std::string host = resolveStateHost(
      fluxUnitKey(userFuncPar, parallelismInfo.shardIdx), hostMap);

    msg->set_messagetype(parallelismInfo.messageType);
    msg->set_hash(parallelismInfo.hash);
    msg->set_parallelismid(parallelismInfo.parallelismIdx);
    msg->set_shardid(std::max(parallelismInfo.shardIdx, 0));

    // Pheromone with Flux's state: a stateful request takes an executor
    // where it goes, which Pheromone's routing of the stateless ones counts
    // -- the planner per host until the next stats, a worker its own idle
    // ones down this pass.
    if (pheromone && (isplanner || host == localHost)) {
        std::lock_guard<std::mutex> lock(fluxAssignedMx);
        if (isplanner) {
            pheromoneAssigned[host]++;
        } else {
            if (!pheromonePassIdle) {
                pheromonePassIdle = pheromoneIdle ? pheromoneIdle() : 1;
            }
            --*pheromonePassIdle;
        }
    }

    return host;
}

std::string StateAwareScheduler::scheduleMessagePheromone(
  const HostMap& hostMap,
  const std::string& userFunc,
  const std::unique_ptr<Message>& msg,
  FluxOpRoutes& routes)
{
    // A stateful request still names its unit as under ModeFlux -- its paridx,
    // and its shard if partitioned -- but nothing is placed: the state is in
    // Redis, read and locked wherever the request runs.
    auto routeIt = routes.find(userFunc);
    if (routeIt == routes.end()) {
        FluxOpRoute route;
        route.node = lookupNode(userFunc);
        if (route.node != nullptr && route.node->type != NodeType::STATELESS) {
            if (fluxIsPartitioned(*route.node)) {
                int shards = fluxPartitionShards > 0 ? fluxPartitionShards : 1;
                route.ring = getFluxHashRing(userFunc, shards);
            } else {
                route.counter = counterOf(userFunc);
            }
        }
        routeIt = routes.emplace(userFunc, std::move(route)).first;
    }
    const FluxOpRoute& route = routeIt->second;
    if (route.node != nullptr && route.node->type != NodeType::STATELESS) {
        auto info =
          getHashAndParallelismIndexFlux(userFunc, *route.node, *msg, &route);
        msg->set_messagetype(info.messageType);
        msg->set_hash(info.hash);
        msg->set_parallelismid(info.parallelismIdx);
        msg->set_shardid(std::max(info.shardIdx, 0));
    } else {
        msg->set_messagetype(0);
    }

    // Worker, as Pheromone's local scheduler: what is triggered here runs
    // here. With no executor idle it waits here for one, and the worker sends
    // it on to the coordinator if none frees up soon -- unless the
    // coordinator is what sent it here.
    if (!isplanner) {
        std::lock_guard<std::mutex> lock(fluxAssignedMx);
        if (!pheromonePassIdle) {
            pheromonePassIdle = pheromoneIdle ? pheromoneIdle() : 1;
        }
        if (*pheromonePassIdle <= 0 && msg->forwardcount() == 0) {
            (*msg->mutable_metricrecorder())[PHEROMONE_DEFER_KEY] =
              faabric::util::getGlobalClock().epochMicros();
        }
        --*pheromonePassIdle;
        return localHost;
    }

    // Planner, as the coordinator: the worker with the most idle executors,
    // as its last stats showed them less what has been sent there since; of
    // those with any idle, one already running the operator first, its
    // executors warm.
    auto snapshot = getClusterSnapshot();
    std::vector<const std::string*> hosts;
    hosts.reserve(hostMap.size());
    for (const auto& [ip, _] : hostMap) {
        hosts.push_back(&ip);
    }
    if (hosts.empty()) {
        throw std::runtime_error("Pheromone: no host to route " + userFunc);
    }
    size_t start = pheromoneNextHost.fetch_add(1, std::memory_order_relaxed);

    std::lock_guard<std::mutex> lock(fluxAssignedMx);
    const std::string* chosen = nullptr;
    std::tuple<bool, bool, int> chosenKey{ false, false, 0 };
    for (size_t i = 0; i < hosts.size(); i++) {
        const std::string& ip = *hosts[(start + i) % hosts.size()];
        int executors = maxExecutorsPerWorker > 0 ? maxExecutorsPerWorker
                                                  : kWorkerDefaultMaxExecutors;
        int busy = 0;
        auto statsIt = snapshot->stats.find(ip);
        if (statsIt != snapshot->stats.end()) {
            const auto& stats = statsIt->second;
            if (stats.paridxcap() > 0) {
                executors = stats.paridxcap();
            }
            busy += static_cast<int>(std::lround(stats.executorsnum()));
            for (const auto& [_, queued] : stats.instancequeuenum()) {
                busy += queued;
            }
        }
        auto assignedIt = pheromoneAssigned.find(ip);
        if (assignedIt != pheromoneAssigned.end()) {
            busy += assignedIt->second;
        }
        int idle = executors - busy;
        std::tuple<bool, bool, int> key{ idle > 0,
                                         snapshot->runs(ip, userFunc),
                                         idle };
        if (chosen == nullptr || key > chosenKey) {
            chosen = &ip;
            chosenKey = key;
        }
    }
    pheromoneAssigned[*chosen]++;
    return *chosen;
}

std::string StateAwareScheduler::scheduleMessage(const HostMap& hostMap,
                                                 const faabric::Message& msg)
{
    auto* nonConstMsg = const_cast<faabric::Message*>(&msg);
    std::unique_ptr<faabric::Message> tempWrapper(nonConstMsg);
    std::string host = scheduleMessage(hostMap, tempWrapper);
    tempWrapper.release();

    return host;
}

std::string StateAwareScheduler::scheduleMessage(
  const HostMap& hostMap,
  const std::unique_ptr<faabric::Message>& msg)
{
    FluxOpRoutes routes;
    return scheduleMessage(hostMap, msg, routes);
}

std::string StateAwareScheduler::scheduleMessage(
  const HostMap& hostMap,
  const std::unique_ptr<faabric::Message>& msg,
  FluxOpRoutes& routes)
{
    if (msg->user().empty() || msg->function().empty()) {
        throw std::runtime_error("User or function is empty");
    }
    std::string userFunc = msg->user() + "_" + msg->function();
    std::string host = "unknown";

    // ModeFlux registers nothing up front, so functionParallelism is empty and
    // cannot be used to tell an operator's kind apart. It dispatches off the
    // DAG instead.
    if (scheduleMode == ModeFlux) {
        host = scheduleMessageFlux(hostMap, userFunc, msg, routes);
    }
    // Stateful or partitioned stateful function
    else if (functionParallelism.contains(userFunc)) {
        // TODO - get parallelism is not thread safe now
        host = scheduleStatefulMessage(hostMap, userFunc, msg);
    }
    // stateless operator
    else {
        if (scheduleMode == ModeBinpack || scheduleMode == ModeApportion ||
            scheduleMode == ModeStepConf) {
            host = scheduleStatelessMessageApportion(userFunc, hostMap, msg);
        } else if (scheduleMode == ModeFaaSPR) {
            host = scheduleStatelessMessageFaaSPR(userFunc, hostMap, msg);
        } else {
            // when scheduleMode is 3, 4, 7, we use round robin
            host = scheduleStatelessMessageRoundRobin(userFunc, hostMap, msg);
        }
    }
    if (host == "unknown") {
        throw std::runtime_error("Host is unknown");
    }
    if (host == localHost) {
        msg->set_isscheduledlocally(true);
    } else {
        msg->set_isscheduledlocally(false);
    }
    return host;
}

bool StateAwareScheduler::keepsLocalShuffledParidx(const faabric::Message& msg)
{
    if (scheduleMode == ModeFlux) {
        return false;
    }
    std::string userFunc = msg.user() + "_" + msg.function();
    faabric::util::SharedLock lock(scheduleMx);
    auto parIt = functionParallelism.find(userFunc);
    // Stateless, or partitioned: the key's hash names the paridx.
    if (parIt == functionParallelism.end() ||
        statePartitionBy.contains(userFunc)) {
        return false;
    }
    int parIdx = msg.parallelismid();
    if (parIdx < 0 || parIdx >= parIt->second) {
        return false;
    }
    auto hostIt = stateHost.find(userFunc + "_" + std::to_string(parIdx));
    return hostIt != stateHost.end() && hostIt->second == localHost;
}

std::vector<std::string> StateAwareScheduler::scheduleMessagesBatch(
  const HostMap& hostMap,
  const std::vector<std::unique_ptr<faabric::Message>>& msgs)
{
    if (hostMap.empty()) {
        SPDLOG_ERROR("Host map is empty, cannot schedule messages");
        throw std::runtime_error("Host map is empty");
    }
    // A new routing pass: what the last one kept here is in the live queues
    // by now.
    if (!isplanner) {
        std::lock_guard<std::mutex> lock(fluxAssignedMx);
        fluxKeptThisPass.clear();
        fluxKeptWorkThisPass = 0;
        fluxPassWork.reset();
        pheromonePassIdle.reset();
    }

    // Planner, static placement: every stateful operator is placed, over all
    // workers, before the first input is routed.
    if (isplanner && scheduleMode == ModeFlux) {
        placeStaticStateFlux(hostMap);
    }

    // Planner: inputs, by when, for the input rate scale.
    if (isplanner && scheduleMode == ModeFlux && !msgs.empty()) {
        std::lock_guard<std::mutex> lock(fluxAssignedMx);
        fluxInputLog.emplace_back(faabric::util::getGlobalClock().epochMicros(),
                                  static_cast<int64_t>(msgs.size()));
    }

    // What each operator's routing needs is looked up once for the pass.
    FluxOpRoutes routes;
    std::vector<std::string> hosts;
    hosts.resize(msgs.size());
    for (int i = 0; i < msgs.size(); i++) {
        hosts[i] = scheduleMessage(hostMap, msgs[i], routes);
    }
    return hosts;
}

// TODO - before repartition. no in flight request.
bool StateAwareScheduler::repartitionParitionedState(
  std::string userFunction,
  std::shared_ptr<std::map<std::string, std::string>> oldStateHost)
{
    SPDLOG_DEBUG("Repartitioning state for {}", userFunction);
    // Select the new hosts and their parallelismIdx for this function.
    std::map<std::string, std::string> newFilteredStateHost;
    for (const auto& [userFuncParIdx, host] : stateHost) {
        if (userFuncParIdx.find(userFunction + "_") == std::string::npos) {
            continue;
        }
        newFilteredStateHost.insert({ userFuncParIdx, host });
    }
    // For all the old State Host, notify the new parallelism.
    std::vector<uint8_t> tmpStateHost =
      faabric::util::serializeMapBinary(newFilteredStateHost);
    std::string newFilteredStateHostStr(tmpStateHost.begin(),
                                        tmpStateHost.end());
    for (const auto& [userFuncParIdx, host] : *oldStateHost) {
        // If the userFuncParallelism is not the userFunction, ignore it.
        if (userFuncParIdx.find(userFunction + "_") == std::string::npos) {
            continue;
        }
        // Inform the new parallelism to the old state server.
        auto [user, function, parallelismId] =
          faabric::util::splitUserFuncPar(userFuncParIdx);
        state::FunctionStateClient cli(
          user, function, std::stoi(parallelismId), host);
        cli.rePartitionState(newFilteredStateHostStr);
    }
    // Send the new parallelism to state server, along with the new map.
    for (const auto& [userFuncParIdx, host] : newFilteredStateHost) {
        // Inform the new parallelism to the old state server.
        auto [user, function, parallelismId] =
          faabric::util::splitUserFuncPar(userFuncParIdx);
        state::FunctionStateClient cli(
          user, function, std::stoi(parallelismId), host);
        cli.combineParState();
    }
    // Wait until get the response from all state server.
    return true;
}

const std::map<std::string, FunctionStateInfo>
StateAwareScheduler::getStateInfo()
{
    SPDLOG_DEBUG("Getting state information");
    // stateHost is no longer written once at schedule time: under ModeFlux
    // resolveStateHost inserts into it as requests are routed.
    faabric::util::SharedLock lock(scheduleMx);
    std::map<std::string, FunctionStateInfo> stateInfo;
    for (const auto& [func, host] : funcStateRegMap) {
        FunctionStateInfo info;
        info.functionName = func;
        info.partitionBy = std::get<0>(host);
        info.stateKey = std::get<1>(host);
        info.parallelism = functionParallelism[func];
        // State Location Information
        for (const auto& [userFuncPar, host] : stateHost) {
            if (userFuncPar.find(func + "_") == std::string::npos) {
                continue;
            }
            std::size_t pos = userFuncPar.rfind('_');
            if (pos != std::string::npos && pos + 1 < userFuncPar.size()) {
                // Extract the substring after the underscore.
                std::string parIdxStr = userFuncPar.substr(pos + 1);
                // Convert the substring to an integer.
                int parIdx = std::stoi(parIdxStr);
                info.stateHost[parIdx] = host;
            } else {
                SPDLOG_ERROR(
                  "Invalid format when finding host of state parallelism.");
            }
        }
        stateInfo[func] = std::move(info);
    }
    return stateInfo;
}

void StateAwareScheduler::updateApp(
  const std::map<std::string, long>& nodeWorkloads,
  const std::map<std::string, std::map<std::string, int>> edgeWeightMap)
{
    if (!application) {
        SPDLOG_WARN("Scheduler: No application registered");
        return;
    }

    for (const auto& [nodeName, workload] : nodeWorkloads) {
        if (!application->getNodes().contains(nodeName)) {
            SPDLOG_WARN("Scheduler: Node {} not found in the application",
                        nodeName);
            continue;
        }
        application->getNodes().at(nodeName)->processedTuples = workload;
        SPDLOG_DEBUG("Scheduler: Node {} processed {} tuples",
                     nodeName,
                     application->getNodes().at(nodeName)->processedTuples);
    }

    application->updateConnectionsWithWeight(edgeWeightMap);
}

void StateAwareScheduler::groupNodesHelper(
  const std::string& nodeName,
  std::vector<NodeGroup>& groups,
  std::unordered_set<std::string>& visited)
{
    if (visited.count(nodeName)) {
        return;
    }

    std::vector<std::shared_ptr<Node>> currentGroup;
    std::string currentPartition = NONE_STRING;

    // Start a stack for DFS
    std::vector<std::string> stack;
    stack.push_back(nodeName);

    while (!stack.empty()) {
        std::string current = stack.back();
        stack.pop_back();

        if (visited.count(current)) {
            continue;
        }

        auto node = application->getNodes().at(current);
        currentGroup.push_back(node);
        visited.insert(current);

        if (node->type == PARTITIONED_STATEFUL) {
            currentPartition = node->partitionBy;
        }

        // Find all successors
        auto connIt = application->getConnections().find(current);
        if (connIt != application->getConnections().end()) {
            for (const auto& succName : connIt->second) {
                auto succ = application->getNodes().at(succName);
                bool canJoin = false;

                if (node->type != STATEFUL && succ->type == STATELESS) {
                    canJoin = true;
                }
                if (node->type != STATEFUL &&
                    succ->type == PARTITIONED_STATEFUL &&
                    (currentPartition == NONE_STRING ||
                     currentPartition == succ->partitionBy)) {
                    canJoin = true;
                }

                if (canJoin && !visited.count(succName)) {
                    // Joinable and not visited: add to this group and DFS next
                    stack.push_back(succName);
                } else if (!visited.count(succName)) {
                    // Not joinable: start as a new group
                    groupNodesHelper(succName, groups, visited);
                }
            }
        }
    }

    // Add the group if not empty
    if (!currentGroup.empty()) {
        groups.emplace_back(currentGroup, currentPartition);
    }
}

void StateAwareScheduler::groupNodesStrictHelper(
  const std::string& nodeName,
  std::vector<NodeGroup>& groups,
  std::unordered_set<std::string>& visited)
{
    if (visited.count(nodeName)) {
        return;
    }

    std::vector<std::shared_ptr<Node>> currentGroup;
    std::string currentPartition = NONE_STRING;

    // Start a stack for DFS
    std::vector<std::string> stack;
    stack.push_back(nodeName);

    while (!stack.empty()) {
        std::string current = stack.back();
        stack.pop_back();

        if (visited.count(current)) {
            continue;
        }

        auto node = application->getNodes().at(current);
        currentGroup.push_back(node);
        visited.insert(current);

        if (node->type == PARTITIONED_STATEFUL) {
            currentPartition = node->partitionBy;
        }

        // Find all successors
        auto connIt = application->getConnections().find(current);
        if (connIt != application->getConnections().end()) {
            for (const auto& succName : connIt->second) {
                auto succ = application->getNodes().at(succName);
                bool canJoin = false;

                if (succ->type == STATELESS) {
                    canJoin = true;
                }
                if (succ->type == PARTITIONED_STATEFUL) {
                    std::string succPartition = succ->partitionBy;
                    bool violate = false;

                    if (currentPartition != NONE_STRING &&
                        currentPartition != succPartition) {
                        violate = true;
                    }
                    for (auto node : currentGroup) {
                        if (!node->inputFeilds.contains(succPartition)) {
                            violate = true;
                        }
                    }
                    if (!violate) {
                        canJoin = true;
                    }
                }

                if (node->type == STATEFUL) {
                    canJoin = false;
                }

                if (canJoin && !visited.count(succName)) {
                    // Joinable and not visited: add to this group and DFS next
                    stack.push_back(succName);
                } else if (!visited.count(succName)) {
                    // Not joinable: start as a new group
                    groupNodesStrictHelper(succName, groups, visited);
                }
            }
        }
    }

    // Add the group if not empty
    if (!currentGroup.empty()) {
        groups.emplace_back(currentGroup, currentPartition);
    }
}

void StateAwareScheduler::groupNodesLooseHelper(
  const std::string& nodeName,
  std::vector<NodeGroup>& groups,
  std::unordered_set<std::string>& visited)
{
    if (visited.count(nodeName)) {
        return;
    }

    std::vector<std::shared_ptr<Node>> currentGroup;
    std::string currentPartition = NONE_STRING;

    // Start a stack for DFS
    std::vector<std::string> stack;
    stack.push_back(nodeName);

    while (!stack.empty()) {
        std::string current = stack.back();
        stack.pop_back();

        if (visited.count(current)) {
            continue;
        }

        auto node = application->getNodes().at(current);
        currentGroup.push_back(node);
        visited.insert(current);

        if (node->type == PARTITIONED_STATEFUL) {
            currentPartition = node->partitionBy;
        }

        // Find all successors
        auto connIt = application->getConnections().find(current);
        if (connIt != application->getConnections().end()) {
            for (const auto& succName : connIt->second) {
                auto succ = application->getNodes().at(succName);
                bool canJoin = false;

                if (succ->type == STATELESS) {
                    canJoin = true;
                }
                if (succ->type == PARTITIONED_STATEFUL) {
                    canJoin = true;
                }

                if (node->type == STATEFUL) {
                    canJoin = false;
                }

                if (canJoin && !visited.count(succName)) {
                    // Joinable and not visited: add to this group and DFS next
                    stack.push_back(succName);
                } else if (!visited.count(succName)) {
                    // Not joinable: start as a new group
                    groupNodesLooseHelper(succName, groups, visited);
                }
            }
        }
    }

    // Add the group if not empty
    if (!currentGroup.empty()) {
        groups.emplace_back(currentGroup, currentPartition);
    }
}

bool StateAwareScheduler::nodeCollocation(
  const std::string& current,
  const std::string& partitionKey,
  const std::unordered_set<std::string>& groupNodeNames)
{
    if (!groupNodeNames.contains(current)) {
        return false;
    }
    auto currentNode = application->getNodes().at(current);
    if (currentNode->type == STATELESS &&
        currentNode->inputFeilds.contains(partitionKey)) {
        return true;
    }
    return false;
}

void StateAwareScheduler::collectCollocation(
  const std::string& current,
  const std::string& psName,
  const std::string& partitionKey,
  std::map<std::string, std::string>& collocateMap,
  const std::unordered_set<std::string>& groupNodeNames)
{
    // If the current node is not collocated with the partition key, return.
    if (!nodeCollocation(current, partitionKey, groupNodeNames)) {
        return;
    }

    auto sources = application->getSource(current);
    for (const auto& srcNode : sources) {
        collectCollocation(
          srcNode->name, psName, partitionKey, collocateMap, groupNodeNames);
    }

    collocateMap[current] = psName;
}

std::map<std::string, ScheduledOperator>
StateAwareScheduler::buildScheduledOperatorsForGroup(
  int groupId,
  const std::vector<std::shared_ptr<Node>>& group,
  const std::map<std::string, std::string>& newOptsCollocateMap,
  const std::map<std::string, std::map<std::string, double>>&
    newStatelessReqWeight,
  const std::map<std::string, std::map<int, double>>& newParStateReqWeight)
  const
{
    std::map<std::string, ScheduledOperator> scheduledOperatorsGroup;
    // If the source of the group is not in the same group, it is the head.
    for (const auto& node : group) {
        // Initialize the information.
        std::string userFunction = node->name;
        auto type = node->type;
        bool isCollocate = false;
        std::string collocatewith = "None";
        int parallelism = 1;
        // IP to weight distribution.
        std::map<std::string, double> weightDist;
        // State instance id to IP Mapping. Only used for stateful
        // operators.
        std::map<int, std::string> parallelismDist;

        if (newOptsCollocateMap.contains(userFunction)) {
            isCollocate = true;
            collocatewith = newOptsCollocateMap.at(userFunction);
        }
        if (functionParallelism.contains(userFunction)) {
            parallelism = functionParallelism.at(userFunction);
        }
        if (type == STATELESS &&
            newStatelessReqWeight.contains(userFunction + "_0")) {
            weightDist = newStatelessReqWeight.at(userFunction + "_0");
        }
        if (type == PARTITIONED_STATEFUL) {
            for (int i = 0; i < parallelism; ++i) {
                std::string userFuncPar =
                  userFunction + "_" + std::to_string(i);
                if (!stateHost.contains(userFuncPar)) {
                    throw std::runtime_error("State host for " + userFuncPar +
                                             " not found");
                }
                auto assignedIp = stateHost.at(userFuncPar);
                parallelismDist[i] = assignedIp;
                if (newParStateReqWeight.contains(userFunction)) {
                    if (newParStateReqWeight.at(userFunction).contains(i)) {
                        weightDist[assignedIp] =
                          newParStateReqWeight.at(userFunction).at(i);
                    } else {
                        SPDLOG_ERROR(
                          "Parallelism {} not found for {}", i, userFunction);
                        throw std::runtime_error(
                          "Parallelism " + std::to_string(i) +
                          " not found for " + userFunction);
                    }
                }
            }
        }
        if (type == STATEFUL) {
            auto instReqRes =
              node->reqResource / static_cast<double>(node->parallelism);
            for (int i = 0; i < parallelism; ++i) {
                std::string userFuncPar =
                  userFunction + "_" + std::to_string(i);
                if (!stateHost.contains(userFuncPar)) {
                    throw std::runtime_error("State host for " + userFuncPar +
                                             " not found");
                }
                auto assignedIp = stateHost.at(userFuncPar);
                parallelismDist[i] = assignedIp;
                // Assuming the weight distribution for each stateful
                // parallelism instance is the same
                weightDist[assignedIp] += instReqRes;
            }
        }

        auto sop = ScheduledOperator(*node,
                                     groupId,
                                     isCollocate,
                                     collocatewith,
                                     parallelism,
                                     weightDist,
                                     parallelismDist,
                                     LocalStatelessOperatorType::UNKNOWN);

        scheduledOperatorsGroup.emplace(node->name, sop);
    }
    return scheduledOperatorsGroup;
}

void StateAwareScheduler::scheduleApp(const HostMap& hostMap)
{
    // ModeFlux does not pin operators to workers, so there is nothing to lay
    // out here: placement follows state ownership, which is claimed on demand
    // in resolveStateHost. Returning before the body also keeps ModeFlux away
    // from the redis.flushAll() the pinning modes do, which would wipe the
    // ownership keys those claims depend on.
    if (scheduleMode == ModeFlux) {
        return;
    }

    //--------------------------------------------------------------------------
    // 1. Calculate the workload of each operator.
    //--------------------------------------------------------------------------

    scheduledOperatorsMap.clear();

    if (!application) {
        SPDLOG_WARN("No application registered");
        return;
    }
    auto& appNodes = application->getNodes();
    if (appNodes.empty()) {
        SPDLOG_WARN("No nodes recorded in the application");
        return;
    }

    // Before quantiseResources, which may overwrite processedTuples.
    if (scheduleMode == ModeFaaSPR) {
        rescheduleAppFaaSPR(hostMap, nullptr);
        return;
    }

    // TODO - scale the number of hosts.
    application->quantiseResources(hostMap.size(), scheduleMode);
    application->showConnections();

    if (isClastPlacement && (scheduleMode == 3 || scheduleMode == 4)) {
        application->quantiseResources(hostMap.size(), 0);
        rescheduleAppBinpack(hostMap);
        return;
    }

    if (scheduleMode == 3 || scheduleMode == 7) {
        rescheduleAppFaaSFlow(hostMap);
        return;
    }

    if (scheduleMode == 0) {
        rescheduleAppBinpack(hostMap);
        return;
    }

    if (scheduleMode == 11) {
        rescheduleAppStepConf(hostMap);
        return;
    }

    SPDLOG_INFO("StateAwareScheduler: Reschedule the application according to "
                "the metrics");

    //--------------------------------------------------------------------------
    // 2. Partition the application into sub-groups.
    //--------------------------------------------------------------------------

    std::vector<NodeGroup> groups;
    std::unordered_set<std::string> visited;

    for (const auto& inputNode : application->getInputNodes()) {
        groupNodesStrictHelper(inputNode, groups, visited);
    }

    {
        std::stringstream ss;
        for (size_t i = 0; i < groups.size(); ++i) {
            const auto& [nodes, partition] = groups[i];

            if (i > 0) {
                ss << "; ";
            }

            ss << "Group " << i << "(partition=\"" << partition << "\"): [";

            bool first = true;
            for (const auto& nodePtr : nodes) {
                if (!first)
                    ss << ", ";
                ss << nodePtr->name;
                first = false;
            }
            ss << "]";
        }

        SPDLOG_INFO("All groups:\n {}", ss.str());
    }
    //--------------------------------------------------------------------------
    // 3. Map groups to hosts.
    //--------------------------------------------------------------------------

    std::map<std::string, double> workerRemaining;
    for (const auto& [ip, host] : hostMap) {
        workerRemaining[ip] = 1.0;
    }

    // For each group, how much resource is allocated to each worker. The order
    // of groups is the same as groups variable.
    // MAP <ip, allocated resource>
    std::vector<std::map<std::string, double>> groupAllocations;

    for (size_t groupIndex = 0; groupIndex < groups.size(); ++groupIndex) {
        double groupReqResource = 0.0;
        for (const auto& node : std::get<0>(groups[groupIndex])) {
            groupReqResource += node->reqResource;
        }

        // Map of this group resource distribution (IP -> allocated resource).
        std::map<std::string, double> groupAllocation;
        // Greedily fill the available workers.
        for (auto& [ip, available] : workerRemaining) {
            if (available <= 0)
                continue;
            if (groupReqResource <= 0)
                break;

            if (available >= groupReqResource) {
                // If the available resource on worker is enough.
                groupAllocation[ip] = groupReqResource;
                available -= groupReqResource;
                groupReqResource = 0;
                break;
            } else {
                // Otherwise (not enough).
                groupAllocation[ip] = available;
                groupReqResource -= available;
                available = 0;
            }
        }

        // 1e-9 is rounding up tolerance.
        if (groupReqResource > 1e-9) {
            SPDLOG_WARN("Not enough resources to assign group {}", groupIndex);
            throw std::runtime_error("Insufficient resources across workers");
        }

        groupAllocations.push_back(groupAllocation);
    }

    //--------------------------------------------------------------------------
    // 4. Arrange the states accordingly.
    // We change the parallelism of partitioned stateful operators to the number
    // of workers in its group. We don't change the parallelism of the stateful
    // function.
    //--------------------------------------------------------------------------

    std::map<std::string, std::string> newStateHost;
    std::map<std::string, int> newFunctionParallelism;
    // MAP <USER_FUNC_PARALLELISM, MAP<IP, proportion>>
    std::map<std::string, std::map<std::string, double>> newStatelessReqWeight;
    // MAP <USER_FUNC, MAP<PARALLELISM_IDX, proportion>>
    std::map<std::string, std::map<int, double>> newParStateReqWeight;

    // For each group, statistics its states and assigns states to workers.
    for (size_t groupIndex = 0; groupIndex < groups.size(); ++groupIndex) {
        const auto& group = std::get<0>(groups[groupIndex]);
        auto groupAllocation = groupAllocations[groupIndex];

        // If the group only has one stateful operator. Assgin it.
        if (group.size() == 1 && group[0]->type == STATEFUL) {
            auto node = group[0];
            std::string UserFunc = node->name;
            // We don't change the parallelism of the stateful function.
            int para = node->parallelism;
            newFunctionParallelism[UserFunc] = para;
            for (int i = 0; i < para; ++i) {
                // Find the worker with the maximum available resource in this
                // group.
                std::string bestWorker;
                double bestAvail = -1.0;
                for (const auto& [ip, value] : groupAllocation) {
                    if (value > bestAvail) {
                        bestAvail = value;
                        bestWorker = ip;
                    }
                }
                newStateHost[UserFunc + "_" + std::to_string(i)] = bestWorker;
                // Update the available resource for the selected worker.
                double reqRes = (node->reqResource) / para;
                groupAllocation[bestWorker] =
                  std::max(0.0, groupAllocation[bestWorker] - reqRes);
            }
            continue;
        }

        // Otherwise, it contains partitioned stateful and stateless operators
        // For partitioned stateful, we assign it to every workers,
        // (who has higher than 10% resource).

        // Sanity check: if the group has stateful operator, throw error.
        for (const auto& node : group) {
            if (node->type == STATEFUL) {
                SPDLOG_ERROR("Group {} contains multiple operators with "
                             "stateful operator {}, which is not "
                             "supported in rescheduling",
                             groupIndex,
                             node->name);
            }
        }

        // Do assign the stateless and partitioned stateful operators.
        double groupResource = 0;
        for (const auto& node : group) {
            groupResource += node->reqResource;
        }

        for (const auto& node : group) {
            std::string userFunc = node->name;
            if (node->type == STATELESS) {
                double nodeReqResource = node->reqResource;
                double scale = nodeReqResource / groupResource;
                std::map<std::string, double> nodeAllocation;
                for (const auto& [ip, groupWeight] : groupAllocation) {
                    double nodeAlloc = groupWeight * scale;
                    if (nodeAlloc > 0) {
                        nodeAllocation[ip] = nodeAlloc;
                    }
                }
                newStatelessReqWeight[userFunc + "_0"] = nodeAllocation;
            }
            if (node->type == PARTITIONED_STATEFUL) {
                int index = 0;
                newFunctionParallelism[userFunc] = groupAllocation.size();
                double nodeReqResource = node->reqResource;
                double scale = nodeReqResource / groupResource;
                for (const auto& [ip, groupWeight] : groupAllocation) {
                    std::string userFuncPar =
                      userFunc + "_" + std::to_string(index);
                    newParStateReqWeight[userFunc][index] = groupWeight * scale;
                    newStateHost[userFuncPar] = ip;
                    index++;
                }
            }
        }
    }

    //--------------------------------------------------------------------------
    // 5. Collocate stateless operators with partitioned stateful operators.
    // For each operator, we try to assign the stateless operators with states
    // being acted up by the following partitioned stateful operators.
    //--------------------------------------------------------------------------
    std::map<std::string, std::string> newOptsCollocateMap;
    for (const auto& group : groups) {
        const auto& groupNodes = std::get<0>(group);

        std::unordered_set<std::string> groupNodeNames;
        for (const auto& node : groupNodes) {
            groupNodeNames.insert(node->name);
        }

        const auto& groupPartition = std::get<1>(group);
        if (groupPartition == NONE_STRING) {
            continue;
        }
        // Fetch the partitioned stateful operators.
        std::vector<std::shared_ptr<Node>> psNodes;
        for (const auto& node : groupNodes) {
            if (node->type == PARTITIONED_STATEFUL) {
                psNodes.push_back(node);
            }
        }
        // For the preceding stateless operators, we try to collocate them with
        // this partitioned stateful operator.
        if (psNodes.empty()) {
            continue;
        }

        for (const auto& psNode : psNodes) {
            const auto& psName = psNode->name;
            auto psNodePartition = psNode->partitionBy;
            auto sources = application->getSource(psName);
            for (const auto& srcNode : sources) {
                collectCollocation(srcNode->name,
                                   psName,
                                   psNodePartition,
                                   newOptsCollocateMap,
                                   groupNodeNames);
            }
        }
    }

    // Update the state host and parallelism info.
    stateHost = newStateHost;
    functionParallelism = newFunctionParallelism;

    // Build the scheduledOperatorsMap
    scheduledOperatorsMap.clear();
    for (int groupId = 0; groupId < groups.size(); ++groupId) {
        auto grpMap =
          buildScheduledOperatorsForGroup(groupId,
                                          std::get<0>(groups[groupId]),
                                          newOptsCollocateMap,
                                          newStatelessReqWeight,
                                          newParStateReqWeight);
        scheduledOperatorsMap.insert(grpMap.begin(), grpMap.end());
    }

    // Init the runtime summary.
    runtimeSummary.initScheduledOperators(
      *application, scheduledOperatorsMap, true, scheduleMode);

    // Initialize the State Information for stateful and partitioned stateful
    // operators.
    stateHashRing.clear();

    redis::Redis& redis = redis::Redis::getState();
    redis.flushAll();
    for (const auto& [stateName, ip] : stateHost) {
        registerStateToRedis(stateName, ip);
    }

    for (const auto& [userFunction, partitionBy] : statePartitionBy) {
        if (!functionParallelism.contains(userFunction)) {
            SPDLOG_ERROR("Function {} has no parallelism", userFunction);
            throw std::runtime_error("Function parallelism not found");
        }
        auto weightDist = newParStateReqWeight[userFunction];
        stateHashRing[userFunction] =
          std::make_shared<faabric::util::ConsistentHashRing>(weightDist);
    }

    printScheduleInfomation();
}

/***
 * The steps of reschedule App:
 * 1. Calculate the workload of each operator, which is based on the executed
 * requests number.
 * 2. Group the operators into groups. TODO - combine the partitioned stateful
 * with same attribute.
 * 3. Map groups to hosts.
 * 4. Arrange the states accordingly.
 * ***/
void StateAwareScheduler::rescheduleApp(
  const HostMap& hostMap,
  const faabric::planner::ApplicationMetrics* metrics)
{
    // ModeFlux does not pin operators to workers, so there is nothing to lay
    // out here: placement follows state ownership, which is claimed on demand
    // in resolveStateHost. Returning before the body also keeps ModeFlux away
    // from the redis.flushAll() the pinning modes do, which would wipe the
    // ownership keys those claims depend on.
    if (scheduleMode == ModeFlux) {
        return;
    }

    //--------------------------------------------------------------------------
    // 1. Calculate the workload of each operator.
    //--------------------------------------------------------------------------

    scheduledOperatorsMap.clear();

    if (!application) {
        SPDLOG_WARN("No application registered");
        return;
    }
    auto& appNodes = application->getNodes();
    if (appNodes.empty()) {
        SPDLOG_WARN("No nodes recorded in the application");
        return;
    }

    // Before quantiseResources, which may overwrite processedTuples.
    if (scheduleMode == ModeFaaSPR) {
        rescheduleAppFaaSPR(hostMap, metrics);
        return;
    }

    // For Binpack, weight each operator's chained calls by their estimated CPU
    // cost so remote-heavy operators get more workers. The coefficient is the
    // cluster-average per-call cost (alpha·localShare + beta·(1-localShare))
    // normalised by t_e, derived from the live metrics. Other modes ignore it.
    faabric::planner::ApplicationMetrics::ScalingSignals signals;
    bool haveSignals = metrics != nullptr;
    if (haveSignals) {
        signals = metrics->getScalingSignals(kChainedCostWindowSec);
    }
    // The CLAST-placement hybrid lays modes 3/4 out with the mode-0 packer, so
    // it needs the mode-0 chained-call pricing too.
    bool clastPlacement =
      isClastPlacement && (scheduleMode == 3 || scheduleMode == 4);
    double chainedCostCoeff = 0.0;
    if ((scheduleMode == 0 || clastPlacement) && haveSignals) {
        chainedCostCoeff = computeChainedCostCoeff(signals);
    }

    // TODO - scale the number of hosts.
    application->quantiseResources(hostMap.size(), scheduleMode, chainedCostCoeff);
    application->showConnections();

    if (clastPlacement) {
        rescheduleAppClastPlacement(
          hostMap, metrics, haveSignals ? &signals : nullptr, chainedCostCoeff);
        return;
    }

    if (scheduleMode == 7) {
        rescheduleAppFaaSFlow(hostMap);
        return;
    }

    if (scheduleMode == 3) {
        rescheduleAppFaaSFlowAdaptive(hostMap, metrics);
        return;
    }

    if (scheduleMode == 4) {
        rescheduleAppNonlinear(hostMap, metrics);
        return;
    }

    if (scheduleMode == 0) {
        rescheduleAppBinpack(
          hostMap, haveSignals ? &signals : nullptr, metrics);
        return;
    }

    if (scheduleMode == 11) {
        rescheduleAppStepConf(hostMap);
        return;
    }

    SPDLOG_INFO("StateAwareScheduler: Reschedule the application according to "
                "the metrics");

    //--------------------------------------------------------------------------
    // 2. Partition the application into sub-groups.
    //--------------------------------------------------------------------------

    std::vector<NodeGroup> groups;
    std::unordered_set<std::string> visited;

    for (const auto& inputNode : application->getInputNodes()) {
        groupNodesStrictHelper(inputNode, groups, visited);
    }

    {
        std::stringstream ss;
        for (size_t i = 0; i < groups.size(); ++i) {
            const auto& [nodes, partition] = groups[i];

            if (i > 0) {
                ss << "; ";
            }

            ss << "Group " << i << "(partition=\"" << partition << "\"): [";

            bool first = true;
            for (const auto& nodePtr : nodes) {
                if (!first)
                    ss << ", ";
                ss << nodePtr->name;
                first = false;
            }
            ss << "]";
        }

        SPDLOG_INFO("All groups:\n {}", ss.str());
    }
    //--------------------------------------------------------------------------
    // 3. Map groups to hosts.
    //--------------------------------------------------------------------------

    std::map<std::string, double> workerRemaining;
    for (const auto& [ip, host] : hostMap) {
        workerRemaining[ip] = 1.0;
    }

    // For each group, how much resource is allocated to each worker. The order
    // of groups is the same as groups variable.
    // MAP <ip, allocated resource>
    std::vector<std::map<std::string, double>> groupAllocations;

    for (size_t groupIndex = 0; groupIndex < groups.size(); ++groupIndex) {
        double groupReqResource = 0.0;
        for (const auto& node : std::get<0>(groups[groupIndex])) {
            groupReqResource += node->reqResource;
        }

        // Map of this group resource distribution (IP -> allocated resource).
        std::map<std::string, double> groupAllocation;
        // Greedily fill the available workers.
        for (auto& [ip, available] : workerRemaining) {
            if (available <= 0)
                continue;
            if (groupReqResource <= 0)
                break;

            if (available >= groupReqResource) {
                // If the available resource on worker is enough.
                groupAllocation[ip] = groupReqResource;
                available -= groupReqResource;
                groupReqResource = 0;
                break;
            } else {
                // Otherwise (not enough).
                groupAllocation[ip] = available;
                groupReqResource -= available;
                available = 0;
            }
        }

        // 1e-9 is rounding up tolerance.
        if (groupReqResource > 1e-9) {
            SPDLOG_WARN("Not enough resources to assign group {}", groupIndex);
            throw std::runtime_error("Insufficient resources across workers");
        }

        groupAllocations.push_back(groupAllocation);
    }

    //--------------------------------------------------------------------------
    // 4. Arrange the states accordingly.
    // We change the parallelism of partitioned stateful operators to the number
    // of workers in its group. We don't change the parallelism of the stateful
    // function.
    //--------------------------------------------------------------------------

    std::map<std::string, std::string> newStateHost;
    std::map<std::string, int> newFunctionParallelism;
    // MAP <USER_FUNC_PARALLELISM, MAP<IP, proportion>>
    std::map<std::string, std::map<std::string, double>> newStatelessReqWeight;
    // MAP <USER_FUNC, MAP<PARALLELISM_IDX, proportion>>
    std::map<std::string, std::map<int, double>> newParStateReqWeight;

    // For each group, statistics its states and assigns states to workers.
    for (size_t groupIndex = 0; groupIndex < groups.size(); ++groupIndex) {
        const auto& group = std::get<0>(groups[groupIndex]);
        auto groupAllocation = groupAllocations[groupIndex];

        // If the group only has one stateful operator. Assgin it.
        if (group.size() == 1 && group[0]->type == STATEFUL) {
            auto node = group[0];
            std::string UserFunc = node->name;
            // We don't change the parallelism of the stateful function.
            int para = node->parallelism;
            newFunctionParallelism[UserFunc] = para;
            for (int i = 0; i < para; ++i) {
                // Find the worker with the maximum available resource in this
                // group.
                std::string bestWorker;
                double bestAvail = -1.0;
                for (const auto& [ip, value] : groupAllocation) {
                    if (value > bestAvail) {
                        bestAvail = value;
                        bestWorker = ip;
                    }
                }
                newStateHost[UserFunc + "_" + std::to_string(i)] = bestWorker;
                // Update the available resource for the selected worker.
                double reqRes = (node->reqResource) / para;
                groupAllocation[bestWorker] =
                  std::max(0.0, groupAllocation[bestWorker] - reqRes);
            }
            continue;
        }

        // Otherwise, it contains partitioned stateful and stateless operators
        // For partitioned stateful, we assign it to every workers,
        // (who has higher than 10% resource).

        // Sanity check: if the group has stateful operator, throw error.
        for (const auto& node : group) {
            if (node->type == STATEFUL) {
                SPDLOG_ERROR("Group {} contains multiple operators with "
                             "stateful operator {}, which is not "
                             "supported in rescheduling",
                             groupIndex,
                             node->name);
            }
        }

        // Do assign the stateless and partitioned stateful operators.
        double groupResource = 0;
        for (const auto& node : group) {
            groupResource += node->reqResource;
        }

        for (const auto& node : group) {
            std::string userFunc = node->name;
            if (node->type == STATELESS) {
                double nodeReqResource = node->reqResource;
                double scale = nodeReqResource / groupResource;
                std::map<std::string, double> nodeAllocation;
                for (const auto& [ip, groupWeight] : groupAllocation) {
                    double nodeAlloc = groupWeight * scale;
                    if (nodeAlloc > 0) {
                        nodeAllocation[ip] = nodeAlloc;
                    }
                }
                newStatelessReqWeight[userFunc + "_0"] = nodeAllocation;
            }
            if (node->type == PARTITIONED_STATEFUL) {
                int index = 0;
                newFunctionParallelism[userFunc] = groupAllocation.size();
                double nodeReqResource = node->reqResource;
                double scale = nodeReqResource / groupResource;
                for (const auto& [ip, groupWeight] : groupAllocation) {
                    std::string userFuncPar =
                      userFunc + "_" + std::to_string(index);
                    newParStateReqWeight[userFunc][index] = groupWeight * scale;
                    newStateHost[userFuncPar] = ip;
                    index++;
                }
            }
        }
    }

    //--------------------------------------------------------------------------
    // 5. Collocate stateless operators with partitioned stateful operators.
    // For each operator, we try to assign the stateless operators with states
    // being acted up by the following partitioned stateful operators.
    //--------------------------------------------------------------------------
    std::map<std::string, std::string> newOptsCollocateMap;
    for (const auto& group : groups) {
        const auto& groupNodes = std::get<0>(group);

        std::unordered_set<std::string> groupNodeNames;
        for (const auto& node : groupNodes) {
            groupNodeNames.insert(node->name);
        }

        const auto& groupPartition = std::get<1>(group);
        if (groupPartition == NONE_STRING) {
            continue;
        }
        // Fetch the partitioned stateful operators.
        std::vector<std::shared_ptr<Node>> psNodes;
        for (const auto& node : groupNodes) {
            if (node->type == PARTITIONED_STATEFUL) {
                psNodes.push_back(node);
            }
        }
        // For the preceding stateless operators, we try to collocate them with
        // this partitioned stateful operator.
        if (psNodes.empty()) {
            continue;
        }

        for (const auto& psNode : psNodes) {
            const auto& psName = psNode->name;
            auto psNodePartition = psNode->partitionBy;
            auto sources = application->getSource(psName);
            for (const auto& srcNode : sources) {
                collectCollocation(srcNode->name,
                                   psName,
                                   psNodePartition,
                                   newOptsCollocateMap,
                                   groupNodeNames);
            }
        }
    }

    // Update the state host and parallelism info.
    stateHost = newStateHost;
    functionParallelism = newFunctionParallelism;

    // Build the scheduledOperatorsMap
    scheduledOperatorsMap.clear();
    for (int groupId = 0; groupId < groups.size(); ++groupId) {
        auto grpMap =
          buildScheduledOperatorsForGroup(groupId,
                                          std::get<0>(groups[groupId]),
                                          newOptsCollocateMap,
                                          newStatelessReqWeight,
                                          newParStateReqWeight);
        scheduledOperatorsMap.insert(grpMap.begin(), grpMap.end());
    }

    // Init the runtime summary.
    runtimeSummary.initScheduledOperators(
      *application, scheduledOperatorsMap, true, scheduleMode);

    // Initialize the State Information for stateful and partitioned stateful
    // operators.
    stateHashRing.clear();

    redis::Redis& redis = redis::Redis::getState();
    redis.flushAll();
    for (const auto& [stateName, ip] : stateHost) {
        registerStateToRedis(stateName, ip);
    }

    for (const auto& [userFunction, partitionBy] : statePartitionBy) {
        if (!functionParallelism.contains(userFunction)) {
            SPDLOG_ERROR("Function {} has no parallelism", userFunction);
            throw std::runtime_error("Function parallelism not found");
        }
        auto weightDist = newParStateReqWeight[userFunction];
        stateHashRing[userFunction] =
          std::make_shared<faabric::util::ConsistentHashRing>(weightDist);
    }

    printScheduleInfomation();
}

NodeGroup& groupContainingNode(std::vector<NodeGroup>& groups,
                               const std::string& nodeName)
{
    for (auto& group : groups) {
        const auto& nodeVector = std::get<0>(group);
        for (const auto& nodePtr : nodeVector) {
            if (nodePtr->name == nodeName) {
                return group;
            }
        }
    }

    SPDLOG_ERROR("Node {} not found in any group", nodeName);
    throw std::runtime_error("Node not found in any group");
}

double getRequireResource(const NodeGroup& group)
{
    double totalResource = 0;
    const auto& nodeVector = std::get<0>(group);
    for (const auto& nodePtr : nodeVector) {
        totalResource += nodePtr->reqResource;
    }
    return totalResource;
}

/**
 * @brief Performs the main greedy grouping algorithm for FaaSFlow scheduling.
 *
 * This function initializes each node as its own group, assigns it to a worker,
 * and then iteratively merges groups based on connection weights and resource
 * constraints until no more merges are possible.
 *
 * @param hostMap A map of available hosts (workers).
 * @param appNodes A map of all nodes in the application.
 * @return A tuple containing:
 * - The final vector of merged NodeGroups.
 * - The final vector of group allocations.
 * - The final map of remaining resources on each worker.
 */
std::tuple<std::vector<NodeGroup>,
           std::vector<std::map<std::string, double>>,
           std::map<std::string, double>>
StateAwareScheduler::groupNodesGreedily(const HostMap& hostMap)
{
    // --- Initial State Setup ---
    auto& appNodes = application->getNodes();

    std::vector<NodeGroup> groups;
    std::vector<std::map<std::string, double>> groupAllocations;
    std::map<std::string, double> workerRemaining;

    for (const auto& [ip, host] : hostMap) {
        workerRemaining[ip] = 1.0;
    }

    // --- Initial Group Creation and Placement (Done ONCE) ---
    // Each node starts as its own group. If reqResource > 1.0 the load is
    // spread across multiple workers (cap 1.0 per worker).
    for (const auto& [nodeName, node] : appNodes) {
        groups.push_back({ { node }, NONE_STRING });

        std::map<std::string, double> nodeAllocation;
        double remaining = node->reqResource;

        while (remaining > 1e-9) {
            // Find the worker with most available capacity not yet used by
            // this node.
            std::string bestWorker;
            double bestAvail = std::numeric_limits<double>::lowest();
            for (const auto& [ip, avail] : workerRemaining) {
                if (nodeAllocation.count(ip))
                    continue;
                if (avail > bestAvail) {
                    bestAvail = avail;
                    bestWorker = ip;
                }
            }
            if (bestWorker.empty())
                break;

            double allocation = std::min(1.0, remaining);
            nodeAllocation[bestWorker] = allocation;
            workerRemaining[bestWorker] -= allocation;
            remaining -= allocation;
        }

        groupAllocations.push_back(std::move(nodeAllocation));
    }

    // --- Iterative Merging Loop ---
    bool merged = true;
    while (merged) {
        merged = false;
        auto connectionsWithWeight = application->getConnectionsWithWeight();

        for (const auto& conn : connectionsWithWeight) {
            auto& inputGroup = groupContainingNode(groups, conn.input);
            auto& outputGroup = groupContainingNode(groups, conn.output);

            if (&inputGroup == &outputGroup) {
                continue;
            }

            double inputResource = getRequireResource(inputGroup);
            double outputResource = getRequireResource(outputGroup);

            SPDLOG_DEBUG("Checking merge for node {} ({} group resources) and "
                         "node {} ({} group resources)",
                         conn.input,
                         inputResource,
                         conn.output,
                         outputResource);
            if (inputResource + outputResource > 1.0) {
                continue;
            }

            // If a merge is possible, set the flag and perform the merge.
            merged = true;

            // Find indices and ensure index1 < index2
            int index1 = -1, index2 = -1;
            for (size_t i = 0; i < groups.size(); ++i) {
                if (&groups[i] == &inputGroup)
                    index1 = i;
                if (&groups[i] == &outputGroup)
                    index2 = i;
            }
            if (index1 > index2)
                std::swap(index1, index2);

            // Free up resources from original groups
            for (const auto& [workerIp, resource] : groupAllocations[index2]) {
                workerRemaining[workerIp] += resource;
            }
            for (const auto& [workerIp, resource] : groupAllocations[index1]) {
                workerRemaining[workerIp] += resource;
            }

            // Perform the merge of nodes and allocations
            auto& target_nodes = std::get<0>(groups[index1]);
            auto& source_nodes = std::get<0>(groups[index2]);
            target_nodes.insert(target_nodes.end(),
                                std::make_move_iterator(source_nodes.begin()),
                                std::make_move_iterator(source_nodes.end()));
            groups.erase(groups.begin() + index2);
            groupAllocations.erase(groupAllocations.begin() + index2);

            NodeGroup& mergedGroup = groups[index1];

            // Find a new worker for the merged group
            double mergedResource = getRequireResource(mergedGroup);
            std::string bestWorker;
            double bestAvail = std::numeric_limits<double>::lowest();
            for (const auto& [ip, avail] : workerRemaining) {
                if (avail >= mergedResource) {
                    bestWorker = ip;
                    break;
                }
                if (avail > bestAvail) {
                    bestAvail = avail;
                    bestWorker = ip;
                }
            }

            // Assign the merged group to the new worker and update state
            workerRemaining[bestWorker] -= mergedResource;
            groupAllocations[index1] = { { bestWorker, mergedResource } };
        }
    }

    if (groups.empty()) {
        SPDLOG_ERROR("No groups formed after greedy grouping");
        throw std::runtime_error("No groups formed after greedy grouping");
    }
    return { groups, groupAllocations, workerRemaining };
}

namespace {

// One chained edge a->b carrying `calls` chained calls per second (absolute).
struct CapEdge
{
    std::string a;
    std::string b;
    double calls;
};

// Exact per-worker CPU load (us/s) for a placement expressed as ABSOLUTE
// processing load: effProc[op][ip] = op's processing cost (us/s) landing on
// worker ip. This is the four-term CoeffEstimator capacity model:
//   L_k = Σ_op effProc[op][k]
//       + alpha·localCalls_k + beta·remoteCalls_k + gamma·#remoteDestHosts_k
// The per-worker fraction of op is recovered as effProc[op][k]/procDemand[op],
// so this works for PARTIAL placements (an operator only partly placed, or a
// not-yet-placed operator represented by its coarse destination hint). For edge
// a->b a call leaving worker k is local with probability frac_b(k) (destination
// routed proportionally to b's weight) and remote otherwise; gamma is charged
// once per distinct remote destination worker k fans out to.
std::map<std::string, double> capEvalWorkerLoadsProc(
  const std::map<std::string, std::map<std::string, double>>& effProc,
  const std::vector<std::string>& ips,
  const std::map<std::string, double>& procDemand,
  const std::vector<CapEdge>& edges,
  double alpha,
  double beta,
  double gamma)
{
    std::map<std::string, double> load;
    for (const auto& ip : ips) {
        load[ip] = 0.0;
    }

    // Processing cost (effProc is already absolute us/s).
    for (const auto& [op, m] : effProc) {
        for (const auto& [ip, v] : m) {
            load[ip] += v;
        }
    }

    // Chained-call cost + distinct remote dest hosts per sender worker.
    std::map<std::string, std::set<std::string>> remoteDestHosts;
    for (const auto& e : edges) {
        auto ia = effProc.find(e.a);
        if (ia == effProc.end()) {
            continue;
        }
        auto da = procDemand.find(e.a);
        if (da == procDemand.end() || da->second <= 0.0) {
            continue;
        }
        auto ib = effProc.find(e.b);
        double db = 0.0;
        if (ib != effProc.end()) {
            auto it = procDemand.find(e.b);
            if (it != procDemand.end()) {
                db = it->second;
            }
        }
        for (const auto& [ipA, vA] : ia->second) {
            double fracA = vA / da->second;
            if (fracA <= 0.0) {
                continue;
            }
            double bFrac = 0.0;
            if (ib != effProc.end() && db > 0.0) {
                auto f = ib->second.find(ipA);
                if (f != ib->second.end()) {
                    bFrac = f->second / db;
                }
            }
            double callsOnA = e.calls * fracA;
            load[ipA] += callsOnA * bFrac * alpha;         // local
            load[ipA] += callsOnA * (1.0 - bFrac) * beta;  // remote
            if (ib != effProc.end() && db > 0.0) {
                for (const auto& [ipB, vB] : ib->second) {
                    if (ipB != ipA && vB > 0.0) {
                        remoteDestHosts[ipA].insert(ipB);
                    }
                }
            }
        }
    }
    if (gamma > 0.0) {
        for (const auto& [ip, hosts] : remoteDestHosts) {
            load[ip] += gamma * static_cast<double>(hosts.size());
        }
    }

    return load;
}

} // namespace

std::tuple<std::vector<NodeGroup>,
           std::vector<std::map<std::string, double>>,
           std::map<std::string, double>>
StateAwareScheduler::groupNodesCapacity(
  const HostMap& hostMap,
  const faabric::planner::ApplicationMetrics::ScalingSignals& sig)
{
    SPDLOG_INFO("Mapping nodes to workers with capacity-aware open-ended "
                "Binpack (mode 0)");

    // Deterministic worker order; workers are opened from this list on demand.
    std::vector<std::string> allIps;
    allIps.reserve(hostMap.size());
    for (const auto& [ip, host] : hostMap) {
        allIps.push_back(ip);
    }
    const int maxHosts = static_cast<int>(allIps.size());

    // ---- Cost model (us, us/s) from the live estimator -----------------------
    const double W = sig.coeffC;
    const double tE = sig.avgExecTime;
    const double alpha = std::max(0.0, sig.alpha);
    const double beta = std::max(0.0, sig.beta);
    const double gamma = std::max(0.0, sig.gamma);
    const double R = std::max(0.0, sig.avgChainedRatio);
    const double budget = W * capacityHeadroom;
    const double EPS = 1e-9;

    // ---- Per-operator absolute processing demand (us/s) ----------------------
    // rate_o = totalLoad · (processedTuples_o / Σ processedTuples), with
    // totalLoad = avgInputRate · (Σ processedTuples / Σ input processedTuples)
    // (= avgInputRate scaled to total processing across the DAG). procDemand =
    // rate_o · t_e. This mirrors the units used by predictBinpackWorkerLoads, so
    // L_k is directly comparable to the budget W. Processing share is taken from
    // raw processedTuples (NOT the chained-weighted preWorkload) because chained
    // cost is modelled explicitly here and must not be double-counted.
    auto& nodes = application->getNodes();
    double totalTuples = 0.0;
    double inputTuples = 0.0;
    for (const auto& [name, node] : nodes) {
        totalTuples += static_cast<double>(std::max<long>(1, node->processedTuples));
    }
    for (const auto& inName : application->getInputNodes()) {
        auto it = nodes.find(inName);
        if (it != nodes.end()) {
            inputTuples +=
              static_cast<double>(std::max<long>(1, it->second->processedTuples));
        }
    }
    double totalLoad = sig.avgInputRate;
    if (inputTuples > 0.0) {
        totalLoad = sig.avgInputRate * (totalTuples / inputTuples);
    }

    std::map<std::string, double> procDemand;
    std::map<std::string, double> procShare;
    for (const auto& [name, node] : nodes) {
        double share =
          static_cast<double>(std::max<long>(1, node->processedTuples)) /
          totalTuples;
        procShare[name] = share;
        procDemand[name] = totalLoad * share * tE;
    }

    // ---- Chained edges with absolute call rates (calls/s) --------------------
    auto edgesW = application->getConnectionsWithWeight();
    double sumW = 0.0;
    for (const auto& e : edgesW) {
        if (e.weight > 0) {
            sumW += e.weight;
        }
    }
    const double totalChained = R * totalLoad;
    std::vector<CapEdge> edges;
    std::map<std::string, double> edgeShare;
    for (const auto& e : edgesW) {
        if (e.weight <= 0) {
            continue;
        }
        double calls = sumW > 0.0 ? totalChained * (e.weight / sumW) : 0.0;
        edgeShare[e.input + "->" + e.output] =
          sumW > 0.0 ? e.weight / sumW : 0.0;
        edges.push_back({ e.input, e.output, calls });
    }

    // DFS order, used only to emit one group per operator (see below).
    auto topo = application->getNodesDFSOrder();

    // Outgoing-edge index: op -> indices of edges leaving it.
    std::map<std::string, std::vector<int>> succEdges;
    for (int i = 0; i < static_cast<int>(edges.size()); ++i) {
        succEdges[edges[i].a].push_back(i);
    }

    // Reverse-topological order (postorder DFS = successors before the node), so
    // that when we place an operator ALL its chained destinations are already
    // placed. This removes the placement<->locality circular dependency: an
    // operator's outgoing chained cost is exact at decision time, and its
    // incoming edges are charged to predecessors' workers when those are placed
    // later. No coarse / destination-hint stage is needed.
    //
    // At each node we recurse into successors in descending chained-weight order,
    // so the heaviest chain is explored (and therefore laid out) first and most
    // contiguously — it gets the nearest leftover capacity of its successor and
    // thus the best chance of a local edge.
    std::vector<std::string> revTopo;
    {
        std::set<std::string> vis;
        const auto& conns = application->getConnections();
        std::function<void(const std::string&)> post =
          [&](const std::string& n) {
              vis.insert(n);
              // Unique successors of n with their chained-call weight (0 if the
              // edge was filtered out as zero-weight above).
              std::map<std::string, double> succCalls;
              auto sit = succEdges.find(n);
              if (sit != succEdges.end()) {
                  for (int ei : sit->second) {
                      succCalls[edges[ei].b] = edges[ei].calls;
                  }
              }
              auto cit = conns.find(n);
              if (cit != conns.end()) {
                  for (const auto& s : cit->second) {
                      succCalls.emplace(s, 0.0);
                  }
              }
              // Heaviest-traffic successor first.
              std::vector<std::pair<double, std::string>> order;
              order.reserve(succCalls.size());
              for (const auto& [s, c] : succCalls) {
                  order.emplace_back(c, s);
              }
              std::sort(order.rbegin(), order.rend());
              for (const auto& [c, s] : order) {
                  if (!vis.count(s)) {
                      post(s);
                  }
              }
              revTopo.push_back(n);
          };
        for (const auto& in : application->getInputNodes()) {
            if (!vis.count(in)) {
                post(in);
            }
        }
        for (const auto& [name, node] : application->getNodes()) {
            if (!vis.count(name)) {
                post(name);
            }
        }
    }

    // ---- Backward single-pass placement (sink-first) -------------------------
    // Place operators in reverse-topological order so that when an operator is
    // placed all its chained destinations are already fixed; capEvalWorkerLoadsProc
    // is then exact. runBackward(scale) runs this pass with the projected load
    // scaled by `scale` (i.e. at input rate scale·lambda_p): it fills every
    // operator with the analytic max-fill and opens workers on demand, returning
    // the placement, the workers used, and whether it saturated (ran out of
    // workers, or an operator's fan-out alone exceeds the budget).
    auto runBackward =
      [&](double scale)
      -> std::tuple<std::map<std::string, std::map<std::string, double>>,
                    std::vector<std::string>,
                    bool> {
        std::map<std::string, double> D; // demand scaled to scale·lambda_p
        for (const auto& [o, d] : procDemand) {
            D[o] = d * scale;
        }
        std::vector<CapEdge> E = edges; // chained rates scaled likewise
        for (auto& e : E) {
            e.calls *= scale;
        }

        std::map<std::string, std::map<std::string, double>> placeAbs;
        std::vector<std::string> opened;
        int nextHostIdx = 0;
        auto openWorker = [&]() -> std::string {
            if (nextHostIdx >= maxHosts) {
                return "";
            }
            std::string ip = allIps[nextHostIdx++];
            opened.push_back(ip);
            return ip;
        };
        openWorker();

        bool saturated = false;
        for (const auto& name : revTopo) {
            auto dit = D.find(name);
            if (dit == D.end() || dit->second <= 0.0) {
                continue;
            }
            double demand = dit->second;

            // Successors are all placed (reverse-topo): destOfO = the workers any
            // successor occupies = o's potential remote destinations.
            std::set<std::string> destOfO;
            for (int ei : succEdges[name]) {
                auto bit = placeAbs.find(E[ei].b);
                if (bit == placeAbs.end()) {
                    continue;
                }
                for (const auto& [ip, v] : bit->second) {
                    if (v > 0.0) {
                        destOfO.insert(ip);
                    }
                }
            }

            // Base load (everything placed so far, excluding o) and each worker's
            // current remote destination set (for the gamma step).
            auto baseLoads =
              capEvalWorkerLoadsProc(placeAbs, opened, D, E, alpha, beta, gamma);
            std::map<std::string, std::set<std::string>> remoteSets;
            if (gamma > 0.0) {
                for (const auto& e : E) {
                    auto ia = placeAbs.find(e.a);
                    if (ia == placeAbs.end()) {
                        continue;
                    }
                    auto ib = placeAbs.find(e.b);
                    if (ib == placeAbs.end()) {
                        continue;
                    }
                    for (const auto& [ipA, vA] : ia->second) {
                        if (vA <= 0.0) {
                            continue;
                        }
                        for (const auto& [ipB, vB] : ib->second) {
                            if (ipB != ipA && vB > 0.0) {
                                remoteSets[ipA].insert(ipB);
                            }
                        }
                    }
                }
            }

            // Per-worker quantities for placing o on k (constant in the amount p):
            //   aff(k) = Σ_{o->b} c_ob (β-α) sh_b(k),  sh_b(k)=Φ[b][k]/D_b
            //   m_k    = 1 + (1/D_o) Σ_{o->b} c_ob[α sh_b(k)+β(1-sh_b(k))]
            //   γ·G_k  = γ · #new remote dest workers k opens for o
            // Max fit: p_max = (budget - baseLoad_k - γ·G_k) / m_k.
            auto affOf = [&](const std::string& k) {
                double a = 0.0;
                for (int ei : succEdges[name]) {
                    const auto& e = E[ei];
                    auto bit = placeAbs.find(e.b);
                    double db = D.count(e.b) ? D.at(e.b) : 0.0;
                    if (bit == placeAbs.end() || db <= 0.0) {
                        continue;
                    }
                    auto f = bit->second.find(k);
                    if (f != bit->second.end()) {
                        a += (f->second / db) * e.calls * (beta - alpha);
                    }
                }
                return a;
            };
            auto slopeOf = [&](const std::string& k) {
                double m = 1.0;
                for (int ei : succEdges[name]) {
                    const auto& e = E[ei];
                    auto bit = placeAbs.find(e.b);
                    double db = D.count(e.b) ? D.at(e.b) : 0.0;
                    if (bit == placeAbs.end() || db <= 0.0) {
                        continue;
                    }
                    double sh = 0.0;
                    auto f = bit->second.find(k);
                    if (f != bit->second.end()) {
                        sh = f->second / db;
                    }
                    m += (e.calls / demand) * (alpha * sh + beta * (1.0 - sh));
                }
                return m;
            };
            auto gammaStep = [&](const std::string& k) {
                if (gamma <= 0.0) {
                    return 0.0;
                }
                auto rit = remoteSets.find(k);
                int g = 0;
                for (const auto& d : destOfO) {
                    if (d == k) {
                        continue;
                    }
                    if (rit == remoteSets.end() || !rit->second.count(d)) {
                        ++g;
                    }
                }
                return gamma * static_cast<double>(g);
            };
            auto maxFit = [&](const std::string& k, double rem) {
                double avail = budget - baseLoads[k] - gammaStep(k);
                if (avail <= EPS) {
                    return 0.0;
                }
                return std::min(rem, std::max(0.0, avail / slopeOf(k)));
            };

            double rem = demand;
            // Fill opened workers, highest locality first (fills the leftover
            // capacity of successors' workers -> local edges).
            std::vector<std::pair<double, std::string>> order;
            order.reserve(opened.size());
            for (const auto& ip : opened) {
                order.emplace_back(affOf(ip), ip);
            }
            std::sort(order.rbegin(), order.rend());
            for (const auto& [a, ip] : order) {
                if (rem <= EPS) {
                    break;
                }
                double p = maxFit(ip, rem);
                if (p > EPS) {
                    placeAbs[name][ip] += p;
                    rem -= p;
                }
            }
            // Open new workers for the remainder.
            while (rem > EPS) {
                std::string fresh = openWorker();
                if (fresh.empty()) {
                    saturated = true;
                    break;
                }
                baseLoads[fresh] = 0.0;
                double p = maxFit(fresh, rem);
                if (p <= EPS) {
                    saturated = true;
                    break;
                }
                placeAbs[name][fresh] += p;
                rem -= p;
            }
            if (saturated) {
                break;
            }
        }
        return { std::move(placeAbs), std::move(opened), saturated };
    };

    // Place at the requested rate. If the cluster is saturated, binary-search the
    // largest sustainable rate whose backward placement fits. Upper bound = the
    // communication-free capacity ceiling (single-worker throughput × workers =
    // maxHosts·budget/ΣD, as a fraction of the requested rate), capped at the
    // requested rate; stop at a coarse tolerance (100 req/s). The planner then
    // admits input at the found rate; the surplus queues/sheds.
    auto initial = runBackward(1.0);
    auto placeAbs = std::move(std::get<0>(initial));
    auto opened = std::move(std::get<1>(initial));
    bool saturated = std::get<2>(initial);
    double lambdaMult = -1.0; // < 0 means "not saturated"

    // Under sustained overload, reuse the cached max-rate placement from a
    // previous saturation search: it only depends on the capacity model, not
    // on the requested rate, so it stays valid while the model inputs are
    // within tolerance (10% on coefficients, 0.05 on DAG shares, identical
    // host set).
    bool reusedSatCache = false;
    if (saturated && capSatCache.valid) {
        auto relClose = [](double a, double b) {
            double m = std::max({ std::fabs(a), std::fabs(b), 1e-9 });
            return std::fabs(a - b) / m <= 0.1;
        };
        auto mapClose = [](const std::map<std::string, double>& a,
                           const std::map<std::string, double>& b) {
            if (a.size() != b.size()) {
                return false;
            }
            for (const auto& [k, v] : a) {
                auto it = b.find(k);
                if (it == b.end() || std::fabs(v - it->second) > 0.05) {
                    return false;
                }
            }
            return true;
        };
        bool usable =
          capSatCache.hostIps == allIps && relClose(capSatCache.W, W) &&
          relClose(capSatCache.tE, tE) && relClose(capSatCache.alpha, alpha) &&
          relClose(capSatCache.beta, beta) &&
          relClose(capSatCache.gamma, gamma) &&
          relClose(capSatCache.chainedRatio, R) &&
          mapClose(capSatCache.procShare, procShare) &&
          mapClose(capSatCache.edgeShare, edgeShare) &&
          sig.avgInputRate > 0.0 &&
          capSatCache.sustainedAbsRate <= sig.avgInputRate;
        if (usable) {
            placeAbs = capSatCache.placeAbs;
            opened = capSatCache.opened;
            lambdaMult =
              std::min(1.0, capSatCache.sustainedAbsRate / sig.avgInputRate);
            reusedSatCache = true;
            SPDLOG_WARN(
              "Capacity Binpack: cluster SATURATED at requested rate; reusing "
              "cached max-rate placement (~{:.2f}x of requested, ~{:.1f} "
              "req/s) on {} workers",
              lambdaMult,
              capSatCache.sustainedAbsRate,
              opened.size());
        }
    }

    if (saturated && !reusedSatCache) {
        double totalD = 0.0;
        for (const auto& [o, d] : procDemand) {
            totalD += d;
        }
        double hi =
          totalD > 0.0 ? std::min(1.0, maxHosts * budget / totalD) : 1.0;
        double lo = 0.0;
        // Convert the absolute search tolerance (req/s, tunable via
        // resetParameter("capacity_search_tol")) into a scale fraction. Clamp
        // it below the search interval width: an absolute tolerance wider
        // than [lo, hi] (low input rates) would otherwise skip the search
        // entirely and keep the saturated partial placement.
        double tolScale = sig.avgInputRate > 0.0
                            ? capacitySearchTolRate / sig.avgInputRate
                            : 0.01;
        tolScale = std::clamp(tolScale, 1e-4, 0.05);
        std::map<std::string, std::map<std::string, double>> bestPlace;
        std::vector<std::string> bestOpened;
        double bestScale = 0.0;
        while (hi - lo > tolScale) {
            double mid = 0.5 * (lo + hi);
            auto probe = runBackward(mid);
            if (!std::get<2>(probe)) { // fits
                bestPlace = std::move(std::get<0>(probe));
                bestOpened = std::move(std::get<1>(probe));
                bestScale = mid;
                lo = mid;
            } else {
                hi = mid;
            }
        }
        if (!bestPlace.empty()) {
            placeAbs = std::move(bestPlace);
            opened = std::move(bestOpened);
            lambdaMult = bestScale;
            // Refresh the saturation cache with this search result.
            capSatCache.valid = true;
            capSatCache.hostIps = allIps;
            capSatCache.W = W;
            capSatCache.tE = tE;
            capSatCache.alpha = alpha;
            capSatCache.beta = beta;
            capSatCache.gamma = gamma;
            capSatCache.chainedRatio = R;
            capSatCache.procShare = procShare;
            capSatCache.edgeShare = edgeShare;
            capSatCache.placeAbs = placeAbs;
            capSatCache.opened = opened;
            capSatCache.sustainedAbsRate = lambdaMult * sig.avgInputRate;
        }
        SPDLOG_WARN(
          "Capacity Binpack: cluster SATURATED at requested rate; scheduling "
          "for max sustainable rate (~{:.2f}x of requested, ~{:.1f} req/s) on "
          "{} workers",
          lambdaMult,
          lambdaMult > 0.0 ? lambdaMult * sig.avgInputRate : 0.0,
          opened.size());
    }

    // ---- Emit one single-node group per operator (groupNodesTopo shape) -------
    std::vector<NodeGroup> groups;
    std::vector<std::map<std::string, double>> groupAllocations;
    std::map<std::string, double> workerRemaining;
    for (const auto& ip : allIps) {
        workerRemaining[ip] = 1.0;
    }
    // Evaluate final loads in the same units as placeAbs: when the placement
    // was scaled down to the max sustainable rate, scale the demand/call
    // totals likewise, so capEvalWorkerLoadsProc recovers true placement
    // fractions (bFrac is a probability and must not shrink with the rate).
    // finalLoads is then the per-worker load at the ADMITTED rate.
    std::map<std::string, double> evalDemand = procDemand;
    std::vector<CapEdge> evalEdges = edges;
    if (lambdaMult > 0.0) {
        for (auto& [op, d] : evalDemand) {
            d *= lambdaMult;
        }
        for (auto& e : evalEdges) {
            e.calls *= lambdaMult;
        }
    }
    auto finalLoads = capEvalWorkerLoadsProc(
      placeAbs, opened, evalDemand, evalEdges, alpha, beta, gamma);
    for (const auto& ip : opened) {
        workerRemaining[ip] = std::max(0.0, 1.0 - finalLoads[ip] / W);
    }

    // Normalise each operator's absolute placement into fractions (Σ_ip = 1).
    for (const auto& [name, node] : topo) {
        std::map<std::string, double> alloc;
        auto it = placeAbs.find(name);
        if (it != placeAbs.end()) {
            double tot = 0.0;
            for (const auto& [ip, v] : it->second) {
                tot += v;
            }
            if (tot > 0.0) {
                for (const auto& [ip, v] : it->second) {
                    alloc[ip] = v / tot;
                }
            }
        }
        if (alloc.empty()) {
            // Fallback: pin to the first opened worker so downstream always has
            // a placement (should only happen for zero-demand operators).
            alloc[opened.front()] = 1.0;
        }
        groups.push_back({ { node }, NONE_STRING });
        groupAllocations.push_back(alloc);
    }

    SPDLOG_INFO("Capacity Binpack (backward): opened {}/{} workers, max worker "
                "load {:.0f}us/s (budget {:.0f}us/s){}",
                opened.size(),
                maxHosts,
                [&]() {
                    double m = 0.0;
                    for (const auto& ip : opened)
                        m = std::max(m, finalLoads[ip]);
                    return m;
                }(),
                budget,
                saturated ? " [SATURATED]" : "");

    return { groups, groupAllocations, workerRemaining };
}

std::tuple<std::vector<NodeGroup>,
           std::vector<std::map<std::string, double>>,
           std::map<std::string, double>>
StateAwareScheduler::groupNodesTopo(const HostMap& hostMap)
{
    SPDLOG_INFO("Maping nodes to operators based on topology");
    if (hostMap.empty()) {
        SPDLOG_ERROR("Host map is empty, cannot schedule.");
        throw std::runtime_error("Host map is empty");
    }
    auto appNodes = application->getNodesDFSOrder();

    std::vector<NodeGroup> groups;
    std::vector<std::map<std::string, double>> groupAllocations;
    std::map<std::string, double> workerRemaining;

    for (const auto& [ip, host] : hostMap) {
        workerRemaining[ip] = 1.0;
    }

    // Contiguous Binpack layout via the shared helper, keyed by slot index;
    // map each slot index back to its IP (hostMap iteration order).
    std::vector<std::string> ipByIdx;
    ipByIdx.reserve(hostMap.size());
    for (const auto& [ip, host] : hostMap) {
        ipByIdx.push_back(ip);
    }

    std::vector<std::pair<std::string, double>> ordered;
    ordered.reserve(appNodes.size());
    for (const auto& [nodeName, node] : appNodes) {
        ordered.emplace_back(nodeName, node->reqResource);
    }

    auto placementByIdx =
      binpackTapeFill(ordered, static_cast<int>(hostMap.size()));

    // Rebuild the per-node IP-keyed allocations and the leftover capacity.
    for (const auto& [nodeName, node] : appNodes) {
        std::map<std::string, double> currentNodeAllocation;
        auto pit = placementByIdx.find(nodeName);
        if (pit != placementByIdx.end()) {
            for (const auto& [idx, amount] : pit->second) {
                const std::string& ip = ipByIdx[idx];
                currentNodeAllocation[ip] += amount;
                workerRemaining[ip] -= amount;
            }
        }
        groups.push_back({ { node }, NONE_STRING });
        groupAllocations.push_back(currentNodeAllocation);
    }
    if (groups.empty()) {
        SPDLOG_ERROR("No groups formed after topo grouping");
        throw std::runtime_error("No groups formed after topo grouping");
    }

    SPDLOG_INFO("--- Final Topo Grouping Results (Total Groups: {}) ---",
                groups.size());

    for (size_t i = 0; i < groups.size(); ++i) {
        const auto& group = groups[i];
        const auto& allocation = groupAllocations[i];

        auto& nodes = std::get<0>(group);
        if (nodes.empty()) {
            SPDLOG_WARN("Group {} has no nodes", i + 1);
            continue;
        }
        // Currently, one node per group
        std::string nodeName = nodes[0]->name;
        SPDLOG_INFO("Group {}: Node=[{}]", i + 1, nodeName);
        SPDLOG_INFO("  -> Worker Allocations: {}", allocation);
    }
    return { groups, groupAllocations, workerRemaining };
}

// Greedy contiguous bin-fill — the deterministic core of the Binpack layout.
// Lay each (key, resource) in `ordered` onto a tape of `numSlots`
// unit-capacity slots, the slot cursor persisting across keys so that adjacent
// operators land on overlapping slots. Returns key -> { slotIndex -> amount
// placed on that slot }. Mirrors the fill loop in groupNodesTopo, including the
// floating-point-dust recovery onto the last slot. Used by both groupNodesTopo
// (which maps slot index -> IP) and predictBinpackLocalShare.
static std::map<std::string, std::map<int, double>> binpackTapeFill(
  const std::vector<std::pair<std::string, double>>& ordered,
  int numSlots)
{
    std::map<std::string, std::map<int, double>> placement;
    if (numSlots <= 0) {
        return placement;
    }

    std::vector<double> slotRemaining(numSlots, 1.0);
    const double TOLERANCE = 1e-9;
    int it = 0;
    for (const auto& [key, resource] : ordered) {
        double remainReq = resource;
        while (remainReq > TOLERANCE) {
            if (it >= numSlots) {
                // Floating-point dust: assign to the last slot.
                placement[key][numSlots - 1] += remainReq;
                slotRemaining[numSlots - 1] -= remainReq;
                remainReq = 0.0;
                break;
            }
            double avail = slotRemaining[it];
            if (avail > TOLERANCE) {
                if (avail >= remainReq) {
                    placement[key][it] += remainReq;
                    slotRemaining[it] -= remainReq;
                    remainReq = 0.0;
                } else {
                    placement[key][it] += avail;
                    remainReq -= avail;
                    slotRemaining[it] = 0.0;
                    ++it;
                }
            } else {
                ++it;
            }
        }
    }
    return placement;
}

std::map<std::string, std::map<int, double>>
StateAwareScheduler::computeBinpackPlacement(int numHosts) const
{
    std::map<std::string, std::map<int, double>> placement;
    if (!application || numHosts <= 0) {
        return placement;
    }

    auto& nodes = application->getNodes();
    if (nodes.empty()) {
        return placement;
    }

    //--------------------------------------------------------------------------
    // Step 1: read each operator's preWorkload — the N-independent share the
    // Binpack quantiser uses, computed at the last reschedule. Floored to 1.0
    // to match computePreWorkloads (and to stay well-defined before the first
    // reschedule, where it degrades to a uniform split). Read-only.
    //--------------------------------------------------------------------------
    std::map<std::string, double> preWorkloads;
    for (const auto& [name, node] : nodes) {
        double pw = node->preWorkload;
        if (pw < 1.0) {
            pw = 1.0;
        }
        preWorkloads[name] = pw;
    }

    //--------------------------------------------------------------------------
    // Step 2: quantise to per-operator reqResource at 0.1-worker granularity,
    // reusing the exact same routine the real Binpack scheduler runs.
    //--------------------------------------------------------------------------
    std::map<std::string, double> reqResource;
    try {
        reqResource =
          Application::quantiseFromPreWorkloads(preWorkloads, numHosts);
    } catch (const std::exception& e) {
        // quantiseFromPreWorkloads throws if it cannot rebalance to 0.1 units.
        // This is only a prediction, so degrade gracefully to the fallback.
        SPDLOG_WARN("computeBinpackPlacement: quantisation failed: {}",
                    e.what());
        return {};
    }

    //--------------------------------------------------------------------------
    // Step 3: lay operators out contiguously on a tape of `numHosts` workers in
    // DFS order, reusing the shared binpackTapeFill helper (the deterministic
    // Binpack layout). placement[op] = { workerIdx -> fraction of op }.
    //--------------------------------------------------------------------------
    std::vector<std::pair<std::string, double>> ordered;
    {
        std::set<std::string> visited;
        const auto& conns = application->getConnections();
        std::function<void(const std::string&)> visit =
          [&](const std::string& n) {
              visited.insert(n);
              auto rIt = reqResource.find(n);
              if (rIt != reqResource.end()) {
                  ordered.emplace_back(n, rIt->second);
              }
              auto cIt = conns.find(n);
              if (cIt != conns.end()) {
                  for (const auto& succ : cIt->second) {
                      if (!visited.count(succ)) {
                          visit(succ);
                      }
                  }
              }
          };
        for (const auto& input : application->getInputNodes()) {
            if (!visited.count(input)) {
                visit(input);
            }
        }
    }

    placement = binpackTapeFill(ordered, numHosts);

    // Normalise each operator's per-worker amounts into fractions summing to 1.
    for (auto& [name, wmap] : placement) {
        double sum = 0.0;
        for (const auto& [w, amt] : wmap) {
            sum += amt;
        }
        if (sum > 0.0) {
            for (auto& [w, amt] : wmap) {
                amt /= sum;
            }
        }
    }

    return placement;
}

double StateAwareScheduler::predictBinpackLocalShare(int numHosts) const
{
    auto placement = computeBinpackPlacement(numHosts);
    if (placement.empty()) {
        return -1.0;
    }

    //--------------------------------------------------------------------------
    // Weighted local share over chained edges. For an edge A->B the
    // source/destination hosts are approximately independent (round-robin /
    // apportion for stateless, hash for partitioned stateful), so the local
    // probability is Σ_w A_w·B_w. Weight each edge by its observed chained call
    // count.
    //--------------------------------------------------------------------------
    auto weightedEdges = application->getConnectionsWithWeight();
    double weightedLocal = 0.0;
    double weightedTotal = 0.0;
    for (const auto& edge : weightedEdges) {
        if (edge.weight <= 0) {
            continue;
        }
        auto aIt = placement.find(edge.input);
        auto bIt = placement.find(edge.output);
        if (aIt == placement.end() || bIt == placement.end()) {
            continue;
        }
        double localFrac = 0.0;
        for (const auto& [w, aFrac] : aIt->second) {
            auto bw = bIt->second.find(w);
            if (bw != bIt->second.end()) {
                localFrac += aFrac * bw->second;
            }
        }
        weightedLocal += edge.weight * localFrac;
        weightedTotal += edge.weight;
    }

    if (weightedTotal <= 0.0) {
        return -1.0;
    }
    return weightedLocal / weightedTotal;
}

std::vector<double> StateAwareScheduler::predictBinpackWorkerLoads(
  int numHosts,
  double totalLoad,
  double tE,
  double alpha,
  double beta,
  double gamma,
  double chainedRatio) const
{
    auto placement = computeBinpackPlacement(numHosts);
    if (placement.empty() || numHosts <= 0 || totalLoad <= 0.0) {
        return {};
    }

    //--------------------------------------------------------------------------
    // Per-operator processing share == preWorkload share, floored to 1.0 to
    // match computeBinpackPlacement. An operator's absolute rate is then
    // totalLoad·share, so the per-worker process rates sum back to totalLoad.
    //--------------------------------------------------------------------------
    auto& nodes = application->getNodes();
    std::map<std::string, double> preWorkloads;
    double preWorkloadSum = 0.0;
    for (const auto& [name, node] : nodes) {
        double pw = node->preWorkload < 1.0 ? 1.0 : node->preWorkload;
        preWorkloads[name] = pw;
        preWorkloadSum += pw;
    }
    if (preWorkloadSum <= 0.0) {
        return {};
    }

    std::vector<double> workerLoads(numHosts, 0.0);

    //--------------------------------------------------------------------------
    // Process cost: each operator's absolute rate (totalLoad · its preWorkload
    // share) attributed to workers by its placement fractions, times tE.
    //--------------------------------------------------------------------------
    for (const auto& [name, wmap] : placement) {
        auto pwIt = preWorkloads.find(name);
        if (pwIt == preWorkloads.end()) {
            continue;
        }
        double rateOp = totalLoad * (pwIt->second / preWorkloadSum);
        for (const auto& [w, frac] : wmap) {
            if (w >= 0 && w < numHosts) {
                workerLoads[w] += rateOp * frac * tE;
            }
        }
    }

    //--------------------------------------------------------------------------
    // Chained-call cost: the total chained calls/s (chainedRatio · totalLoad)
    // split across edges by their observed weight, then attributed to the
    // worker running the source operator (share A_w). Each such call is local
    // with probability B_w (destination also on w) and remote otherwise.
    //--------------------------------------------------------------------------
    auto weightedEdges = application->getConnectionsWithWeight();
    double weightTotal = 0.0;
    for (const auto& edge : weightedEdges) {
        if (edge.weight > 0) {
            weightTotal += edge.weight;
        }
    }
    // Distinct remote dest workers each source worker fans out to. A fixed
    // gamma cost is charged once per entry below (per-host overhead, not
    // per-call), so it is independent of how many calls each edge carries.
    std::vector<std::set<int>> remoteDestHosts(numHosts);
    if (weightTotal > 0.0 && chainedRatio > 0.0) {
        double totalChainedPerSec = chainedRatio * totalLoad;
        for (const auto& edge : weightedEdges) {
            if (edge.weight <= 0) {
                continue;
            }
            auto aIt = placement.find(edge.input);
            auto bIt = placement.find(edge.output);
            if (aIt == placement.end() || bIt == placement.end()) {
                continue;
            }
            double edgeCallsPerSec =
              totalChainedPerSec * (edge.weight / weightTotal);
            for (const auto& [w, aFrac] : aIt->second) {
                if (w < 0 || w >= numHosts || aFrac <= 0.0) {
                    continue;
                }
                double bFrac = 0.0;
                auto bw = bIt->second.find(w);
                if (bw != bIt->second.end()) {
                    bFrac = bw->second;
                }
                double callsOnW = edgeCallsPerSec * aFrac;
                workerLoads[w] += callsOnW * bFrac * alpha;        // local
                workerLoads[w] += callsOnW * (1.0 - bFrac) * beta; // remote

                // Record every distinct remote destination worker (w' != w
                // with a non-zero placement fraction) this source worker w
                // sends to, for the per-host gamma cost below.
                for (const auto& [destW, destFrac] : bIt->second) {
                    if (destW != w && destW >= 0 && destW < numHosts &&
                        destFrac > 0.0) {
                        remoteDestHosts[w].insert(destW);
                    }
                }
            }
        }
    }

    // Fixed per-destination-host overhead: gamma us per distinct remote worker.
    if (gamma > 0.0) {
        for (int w = 0; w < numHosts; ++w) {
            workerLoads[w] += gamma * static_cast<double>(remoteDestHosts[w].size());
        }
    }

    return workerLoads;
}

double StateAwareScheduler::computeChainedCostCoeff(
  const faabric::planner::ApplicationMetrics::ScalingSignals& signals)
{
    double tE = signals.avgExecTime;
    double R = signals.avgChainedRatio;
    if (tE <= 0.0 || R <= 0.0) {
        return 0.0;
    }

    // Cluster-average fraction of chained calls that stay host-local.
    double localShare = signals.avgLocalChainedRatio / R;
    localShare = std::clamp(localShare, 0.0, 1.0);

    // Blended per-call cost (us), then normalise by t_e so the coefficient is
    // in units of processed tuples (the same unit as Node::processedTuples).
    double perCallCost =
      signals.alpha * localShare + signals.beta * (1.0 - localShare);
    if (perCallCost <= 0.0) {
        return 0.0;
    }
    return perCallCost / tE;
}

void StateAwareScheduler::rescheduleAppBinpack(
  const HostMap& hostMap,
  const faabric::planner::ApplicationMetrics::ScalingSignals* signals,
  const faabric::planner::ApplicationMetrics* metrics)
{
    SPDLOG_INFO("Rescheduling the application in Binpack Mode");
    // 1. Map and assign operators to hosts.
    //    Use the capacity-aware open-ended packer once the estimator has warmed
    //    up (valid C / exec time / input rate); otherwise fall back to the
    //    legacy topology tape layout (e.g. on the first schedule).
    bool useCapacity = signals != nullptr && signals->coeffC > 0.0 &&
                       signals->avgExecTime > 0.0 && signals->avgInputRate > 0.0;
    auto [groups, groupAllocations, workerRemaining] =
      useCapacity ? groupNodesCapacity(hostMap, *signals)
                  : groupNodesTopo(hostMap);

    commitGroupAllocations(groups, groupAllocations);
    if (signals != nullptr && scheduleMode == 0) {
        applyExecutorDist(*signals, metrics);
    }
}

std::map<std::string, double> StateAwareScheduler::perOperatorExecTime(
  const faabric::planner::ApplicationMetrics* metrics) const
{
    std::map<std::string, double> execTime;
    if (metrics == nullptr) {
        return execTime;
    }

    // snapshot() carries a running average and a cumulative count per
    // instance, so folding parallelism instances back into their operator is a
    // count-weighted mean.
    std::map<std::string, double> weightedSum;
    std::map<std::string, long> counts;
    for (const auto& [instanceName, snap] :
         metrics->getInstanceLifecycleSnapshots()) {
        if (snap.count <= 0 || snap.workerExecTime <= 0.0) {
            continue;
        }
        std::string opName;
        try {
            auto parts = faabric::util::splitUserFuncPar(instanceName);
            opName = std::get<0>(parts) + "_" + std::get<1>(parts);
        } catch (const std::invalid_argument&) {
            SPDLOG_WARN("Executor budget: cannot parse instance name {}",
                        instanceName);
            continue;
        }
        weightedSum[opName] += snap.workerExecTime * (double)snap.count;
        counts[opName] += snap.count;
    }

    for (const auto& [opName, sum] : weightedSum) {
        long n = counts.at(opName);
        if (n > 0) {
            execTime[opName] = sum / (double)n;
        }
    }
    return execTime;
}

void StateAwareScheduler::applyExecutorDist(
  const faabric::planner::ApplicationMetrics::ScalingSignals& sig,
  const faabric::planner::ApplicationMetrics* metrics)
{
    // --- 1. Cluster-wide budget -------------------------------------------
    // E_new = E_old * (inputRate / throughput). The ratio is the calibration:
    // E_old executors sustained `throughput` req/s, so serving `inputRate`
    // req/s needs that many times more. When input and throughput match the
    // budget holds steady.
    if (sig.avgTotalExecutors <= 0.0 || sig.avgThroughput <= 0.0 ||
        sig.avgInputRate <= 0.0) {
        SPDLOG_DEBUG("Executor budget: signals not usable yet (executors={:.1f}"
                     ", throughput={:.1f}, inputRate={:.1f}); leaving "
                     "executorDist empty",
                     sig.avgTotalExecutors,
                     sig.avgThroughput,
                     sig.avgInputRate);
        return;
    }

    double totalExecutors =
      sig.avgTotalExecutors * (sig.avgInputRate / sig.avgThroughput);
    double growthCeiling = sig.avgTotalExecutors * execBudgetGrowthCap;
    if (totalExecutors > growthCeiling) {
        SPDLOG_WARN("Executor budget: {:.1f} capped to {:.1f} by the growth cap"
                    " ({:.1f}x of {:.1f} running)",
                    totalExecutors,
                    growthCeiling,
                    execBudgetGrowthCap,
                    sig.avgTotalExecutors);
        totalExecutors = growthCeiling;
    }

    // --- 2. Split across operators by CPU demand --------------------------
    // demand_o = processedTuples_o * t_e,o. Only the ratio between operators
    // matters, so both factors may stay in their raw cumulative units.
    // reqResource is deliberately NOT used here: it is quantised to 0.1-worker
    // steps and normalised to sum to numHosts, which discards exactly the
    // magnitude information this split needs.
    auto execTime = perOperatorExecTime(metrics);

    std::map<std::string, double> demand;
    double totalDemand = 0.0;
    bool haveExecTime = !execTime.empty();
    for (const auto& [name, sop] : scheduledOperatorsMap) {
        double tuples = static_cast<double>(std::max<long>(
          1, sop.node.processedTuples));
        auto it = execTime.find(name);
        if (haveExecTime && it == execTime.end()) {
            // An operator with no completed request yet has no measured
            // latency. Falling back to the cluster average for it alone keeps
            // the split defined without dragging every other operator onto the
            // average too.
            demand[name] = tuples * std::max(1.0, sig.avgExecTime);
        } else if (haveExecTime) {
            demand[name] = tuples * it->second;
        } else {
            // No per-operator latency at all: degrade to the tuple-count-only
            // weighting, i.e. the pre-existing behaviour.
            demand[name] = tuples;
        }
        totalDemand += demand[name];
    }
    if (totalDemand <= 0.0) {
        SPDLOG_WARN("Executor budget: total demand is 0, skipping");
        return;
    }
    if (!haveExecTime) {
        SPDLOG_WARN("Executor budget: no per-operator exec latency yet, "
                    "splitting on processedTuples alone");
    }

    // --- 3. Split each operator across its workers by weightDist ----------
    // weightDist is normalised per operator here because the two Binpack
    // packers scale it differently: groupNodesTopo sums to reqResource (worker
    // fractions) while groupNodesCapacity sums to 1 (traffic fractions). Only
    // the relative split across hosts is meaningful either way.
    int grandTotal = 0;
    for (auto& [name, sop] : scheduledOperatorsMap) {
        sop.executorDist.clear();

        double opExecutors = totalExecutors * (demand.at(name) / totalDemand);

        double weightSum = 0.0;
        for (const auto& [ip, w] : sop.weightDist) {
            weightSum += w;
        }
        if (weightSum <= 0.0 || opExecutors <= 0.0) {
            // No placement (or no demand): give every host holding this
            // operator a single executor so it stays runnable.
            for (const auto& [ip, w] : sop.weightDist) {
                sop.executorDist[ip] = 1;
                grandTotal += 1;
            }
            continue;
        }

        for (const auto& [ip, w] : sop.weightDist) {
            // Ceiling per the agreed rule: a host holding any share of an
            // operator always gets at least one executor, and the cluster-wide
            // total is allowed to overshoot the budget as a result.
            int n = static_cast<int>(std::ceil(opExecutors * (w / weightSum)));
            if (n < 1) {
                n = 1;
            }
            sop.executorDist[ip] = n;
            grandTotal += n;
        }
    }

    SPDLOG_INFO("Executor budget: {:.1f} req/s in / {:.1f} req/s out over "
                "{:.1f} executors -> budget {:.1f}, {} after per-worker ceiling",
                sig.avgInputRate,
                sig.avgThroughput,
                sig.avgTotalExecutors,
                totalExecutors,
                grandTotal);

    for ([[maybe_unused]] const auto& [name, sop] : scheduledOperatorsMap) {
        SPDLOG_INFO("Executor budget: {} demand={:.0f} ({:.1f}% of total, "
                    "tuples={}, execTime={:.1f}us) -> {}",
                    name,
                    demand.at(name),
                    100.0 * demand.at(name) / totalDemand,
                    sop.node.processedTuples,
                    execTime.count(name) ? execTime.at(name) : 0.0,
                    sop.executorDist);
    }
}

void StateAwareScheduler::commitGroupAllocations(
  const std::vector<NodeGroup>& groups,
  const std::vector<std::map<std::string, double>>& groupAllocations)
{
    // 2. Arrange the states accordingly.
    std::map<std::string, std::string> newStateHost;
    std::map<std::string, int> newFunctionParallelism;
    // MAP <USER_FUNC_PARALLELISM, MAP<IP, proportion>>
    std::map<std::string, std::map<std::string, double>> newStatelessReqWeight;
    // MAP <USER_FUNC, MAP<PARALLELISM_IDX, proportion>>
    std::map<std::string, std::map<int, double>> newParStateReqWeight;

    for (size_t groupIndex = 0; groupIndex < groups.size(); ++groupIndex) {
        const auto& group = std::get<0>(groups[groupIndex]);
        auto groupAllocation = groupAllocations[groupIndex];

        double groupResource = 0;
        for (const auto& node : group) {
            groupResource += node->reqResource;
        }

        for (const auto& node : group) {
            std::string userFunc = node->name;
            if (node->type == STATELESS) {
                // STATELESS: Assign it to all workers evenly.
                double nodeReqResource = node->reqResource;
                double scale = nodeReqResource / groupResource;
                std::map<std::string, double> nodeAllocation;
                for (const auto& [ip, groupWeight] : groupAllocation) {
                    double nodeAlloc = groupWeight * scale;
                    if (nodeAlloc > 0) {
                        nodeAllocation[ip] = nodeAlloc;
                    }
                }
                newStatelessReqWeight[userFunc + "_0"] = nodeAllocation;
            } else if (node->type == PARTITIONED_STATEFUL) {
                // P_STATEFUL: Assign it to all workers evenly.
                int index = 0;
                newFunctionParallelism[userFunc] = groupAllocation.size();
                double nodeReqResource = node->reqResource;
                double scale = nodeReqResource / groupResource;
                for (const auto& [ip, groupWeight] : groupAllocation) {
                    std::string userFuncPar =
                      userFunc + "_" + std::to_string(index);
                    newParStateReqWeight[userFunc][index] = groupWeight * scale;
                    newStateHost[userFuncPar] = ip;
                    index++;
                }
            } else if (node->type == STATEFUL) {
                // STATEFUL: we assign it to workers with round-robin.
                int para = node->parallelism;
                newFunctionParallelism[userFunc] = para;
                for (int i = 0; i < para; ++i) {
                    int workerRB = i % groupAllocation.size();
                    std::string worker =
                      faabric::util::getNthKey(groupAllocation, workerRB);
                    newStateHost[userFunc + "_" + std::to_string(i)] = worker;
                }
            }
        }
    }

    //--------------------------------------------------------------------------
    // 3. Greedy IP remapping per group to minimise state migration.
    //    Since all workers are homogeneous, we can permute IPs within each
    //    group without affecting load distribution.
    //    Score priority: (1) state partition locality (+2 per match),
    //                    (2) identity preference / operator locality (+1).
    //--------------------------------------------------------------------------
    for (size_t gi = 0; gi < groups.size(); ++gi) {
        const auto& groupAllocation = groupAllocations[gi];
        if (groupAllocation.size() <= 1)
            continue;

        std::set<std::string> ipSet;
        for (const auto& [ip, _] : groupAllocation)
            ipSet.insert(ip);

        // scoreMx[newIp][oldIp] = benefit of the bijection φ(newIp)=oldIp.
        // Priority 1 (+1000 per match): stateful state partition stays on its
        // old host. Priority 2 (up to ~999): stateless traffic overlap
        // min(newW,oldW)*10 per op. The multiplier gap ensures state always
        // dominates stateless in the ranking.
        std::map<std::string, std::map<std::string, int>> scoreMx;
        for (const auto& newIp : ipSet)
            for (const auto& oldIp : ipSet)
                scoreMx[newIp][oldIp] = 0;

        // Priority 1: stateful state locality.
        for (const auto& [key, newIp] : newStateHost) {
            if (!ipSet.count(newIp))
                continue;
            auto it = stateHost.find(key);
            if (it != stateHost.end() && ipSet.count(it->second))
                scoreMx[newIp][it->second] += 1000;
        }

        // Priority 2: stateless operator locality.
        // For φ(newIp)=oldIp, score += min(new_weight[newIp],
        // old_weight[oldIp]) * 10 per stateless operator. This favours mappings
        // where the physical host oldIp continues to handle a similar
        // proportion of stateless traffic.
        for (const auto& [funcPar, wMap] : newStatelessReqWeight) {
            bool inGroup =
              std::any_of(wMap.begin(), wMap.end(), [&ipSet](const auto& kv) {
                  return ipSet.count(kv.first) > 0;
              });
            if (!inGroup)
                continue;
            std::string func = funcPar.substr(0, funcPar.rfind('_'));
            auto sopIt = scheduledOperatorsMap.find(func);
            if (sopIt == scheduledOperatorsMap.end())
                continue;
            for (const auto& [newIp, newW] : wMap) {
                if (!ipSet.count(newIp))
                    continue;
                for (const auto& oldIp : ipSet) {
                    double oldW = 0;
                    auto wit = sopIt->second.weightDist.find(oldIp);
                    if (wit != sopIt->second.weightDist.end())
                        oldW = wit->second;
                    scoreMx[newIp][oldIp] +=
                      static_cast<int>(std::min(newW, oldW) * 10);
                }
            }
        }

        // Greedy bipartite matching: maximise Σ scoreMx[newIp][φ(newIp)].
        std::vector<std::tuple<int, std::string, std::string>> cands;
        cands.reserve(ipSet.size() * ipSet.size());
        for (const auto& newIp : ipSet)
            for (const auto& oldIp : ipSet)
                cands.emplace_back(scoreMx[newIp][oldIp], newIp, oldIp);
        std::sort(cands.rbegin(), cands.rend());

        std::map<std::string, std::string> ipRemap;
        std::set<std::string> freeNew = ipSet;
        std::set<std::string> freeOld = ipSet;

        for (const auto& [s, newIp, oldIp] : cands) {
            if (freeNew.count(newIp) && freeOld.count(oldIp)) {
                ipRemap[newIp] = oldIp;
                freeNew.erase(newIp);
                freeOld.erase(oldIp);
            }
        }
        for (const auto& newIp : freeNew) {
            ipRemap[newIp] = *freeOld.begin();
            freeOld.erase(freeOld.begin());
        }

        // Skip groups where the mapping is the identity.
        bool changed = false;
        for (const auto& [k, v] : ipRemap)
            if (k != v) {
                changed = true;
                break;
            }
        if (!changed)
            continue;

        for ([[maybe_unused]] const auto& [k, v] : ipRemap)
            SPDLOG_DEBUG("Binpack group {}: remap {} -> {}", gi, k, v);

        // Apply to newStateHost.
        for (auto& [key, ip] : newStateHost)
            if (ipRemap.count(ip))
                ip = ipRemap.at(ip);

        // Apply to newStatelessReqWeight (IP-keyed weight maps).
        for (auto& [funcPar, wMap] : newStatelessReqWeight) {
            bool inGroup =
              std::any_of(wMap.begin(), wMap.end(), [&ipSet](const auto& kv) {
                  return ipSet.count(kv.first);
              });
            if (!inGroup)
                continue;
            std::map<std::string, double> remapped;
            for (const auto& [ip, w] : wMap)
                remapped[ipRemap.count(ip) ? ipRemap.at(ip) : ip] = w;
            wMap = std::move(remapped);
        }
    }

    //--------------------------------------------------------------------------
    // 4. Build the scheduledOperatorsMap.
    //--------------------------------------------------------------------------

    // Update the state host and parallelism info.
    stateHost = newStateHost;
    functionParallelism = newFunctionParallelism;

    // Build the scheduledOperatorsMap
    scheduledOperatorsMap.clear();
    for (int groupId = 0; groupId < groups.size(); ++groupId) {
        auto grpMap =
          buildScheduledOperatorsForGroup(groupId,
                                          std::get<0>(groups[groupId]),
                                          {},
                                          newStatelessReqWeight,
                                          newParStateReqWeight);
        scheduledOperatorsMap.insert(grpMap.begin(), grpMap.end());
    }

    // Init the runtime summary.
    runtimeSummary.initScheduledOperators(
      *application, scheduledOperatorsMap, true, scheduleMode);

    // Initialize the State Information for stateful and partitioned stateful
    // operators.
    stateHashRing.clear();

    redis::Redis& redis = redis::Redis::getState();
    redis.flushAll();
    for (const auto& [stateName, ip] : stateHost) {
        registerStateToRedis(stateName, ip);
    }

    for (const auto& [userFunction, partitionBy] : statePartitionBy) {
        if (!functionParallelism.contains(userFunction)) {
            SPDLOG_ERROR("Function {} has no parallelism", userFunction);
            throw std::runtime_error("Function parallelism not found");
        }
        auto weightDist = newParStateReqWeight[userFunction];
        stateHashRing[userFunction] =
          std::make_shared<faabric::util::ConsistentHashRing>(weightDist);
    }

    printScheduleInfomation();
}

//--------------------------------------------------------------------------
// Schedule mode 4: scaling by non-linear performance model + soft-affinity
// placement (Zhang et al., HPCC'24).
//--------------------------------------------------------------------------

long StateAwareScheduler::predictNonlinearInstanceTotal(
  double inputRate,
  const faabric::planner::ApplicationMetrics::ScalingSignals& signals) const
{
    if (!application || inputRate <= 0.0) {
        return -1;
    }
    auto& nodes = application->getNodes();
    if (nodes.empty()) {
        return -1;
    }

    // Per-operator exec time from the last lifecycle snapshots (cumulative
    // averages, count-weighted across the operator's instances), falling
    // back to the cluster average.
    std::map<std::string, double> teNum;
    std::map<std::string, long> teDen;
    for (const auto& [inst, s] : nlLastSnap) {
        auto pos = inst.rfind('_');
        if (pos == std::string::npos || s.count <= 0 ||
            s.workerExecTime <= 0.0) {
            continue;
        }
        std::string op = inst.substr(0, pos);
        teNum[op] += s.workerExecTime * static_cast<double>(s.count);
        teDen[op] += s.count;
    }

    // Demand split, same derivation as rescheduleAppNonlinear but at the
    // hypothetical input rate.
    double totalTuples = 0.0;
    double inputTuples = 0.0;
    for (const auto& [name, node] : nodes) {
        totalTuples +=
          static_cast<double>(std::max<long>(1, node->processedTuples));
    }
    for (const auto& inName : application->getInputNodes()) {
        auto it = nodes.find(inName);
        if (it != nodes.end()) {
            inputTuples += static_cast<double>(
              std::max<long>(1, it->second->processedTuples));
        }
    }
    double totalLoad = inputRate;
    if (inputTuples > 0.0) {
        totalLoad = inputRate * (totalTuples / inputTuples);
    }

    long total = 0;
    for (const auto& [name, node] : nodes) {
        long p = 1;
        auto dit = teDen.find(name);
        double te = (dit != teDen.end() && dit->second > 0)
                      ? teNum.at(name) / static_cast<double>(dit->second)
                      : signals.avgExecTime;
        double share =
          static_cast<double>(std::max<long>(1, node->processedTuples)) /
          totalTuples;
        double rate = totalLoad * share;
        if (te > 0.0 && rate > 0.0) {
            double cInst = nlCpuBudgetPerExecutorUs / te; // records/s
            // r(p) is clamped to <= nlMaxOverheadRatio, so the smallest
            // satisfying p is bounded by the demand at worst-case overhead.
            // The demand is deliberately NOT capped by cluster capacity;
            // excess instances are overcommitted at placement time.
            long pMax = static_cast<long>(std::ceil(
                          rate / (cInst * (1.0 - nlMaxOverheadRatio) *
                                  capacityHeadroom))) +
                        1;
            for (; p < pMax; ++p) {
                double capEff = p * cInst * (1.0 - nlPredictR(name, p)) *
                                capacityHeadroom;
                if (capEff >= rate) {
                    break;
                }
            }
        }
        total += std::max<long>(1, p);
    }
    return total;
}

void StateAwareScheduler::nlCollectSamples(
  const std::map<std::string, faabric::planner::InstanceMetrics::Snapshot>&
    snaps)
{
    // Per-operator interval sums, weighted by each instance's message count.
    std::map<std::string, double> tsSum;
    std::map<std::string, double> teSum;
    std::map<std::string, long> msgCount;

    for (const auto& [inst, cur] : snaps) {
        auto pit = nlLastSnap.find(inst);
        if (pit == nlLastSnap.end()) {
            continue;
        }
        const auto& prev = pit->second;
        long d = cur.count - prev.count;
        if (d <= 0) {
            continue;
        }
        // Interval per-message average recovered from two cumulative
        // averages. dispatchTime only averages the non-negative samples
        // (no-NTP guard), so its delta is a slight approximation.
        auto delta = [&](double a2, double a1) {
            return (a2 * static_cast<double>(cur.count) -
                    a1 * static_cast<double>(prev.count)) /
                   static_cast<double>(d);
        };
        double ts = delta(cur.plannerQueueTime, prev.plannerQueueTime) +
                    delta(cur.plannerConsumeTime, prev.plannerConsumeTime) +
                    delta(cur.dispatchTime, prev.dispatchTime) +
                    delta(cur.workerQueueTime, prev.workerQueueTime);
        double te = delta(cur.workerExecTime, prev.workerExecTime);
        if (te <= 0.0) {
            continue;
        }
        auto pos = inst.rfind('_');
        if (pos == std::string::npos) {
            continue;
        }
        std::string op = inst.substr(0, pos);
        tsSum[op] += std::max(0.0, ts) * static_cast<double>(d);
        teSum[op] += te * static_cast<double>(d);
        msgCount[op] += d;
    }

    bool newSamples = false;
    for (const auto& [op, cnt] : msgCount) {
        if (cnt <= 0 || teSum[op] <= 0.0) {
            continue;
        }
        auto lit = nlLastParallelism.find(op);
        if (lit == nlLastParallelism.end() || lit->second <= 0) {
            // Interval parallelism unknown (operator appeared between two
            // reschedules); the sample cannot be tagged with a p.
            continue;
        }
        double r = tsSum[op] / (tsSum[op] + teSum[op]);
        auto& buf = nlSamples[op];
        buf.emplace_back(static_cast<double>(lit->second), r);
        if (buf.size() > 64) {
            buf.erase(buf.begin());
        }
        nlFits[op] = nlFitCurve(buf, nlMinFitSamples);
        newSamples = true;
        SPDLOG_INFO("Non-linear mode: sample op={} p={} r={:.4f} ({} msgs) -> "
                    "fit(k={:.3f}, b={:.3f}, valid={})",
                    op,
                    lit->second,
                    r,
                    cnt,
                    nlFits[op].k,
                    nlFits[op].b,
                    nlFits[op].valid);
    }

    if (newSamples) {
        std::vector<std::pair<double, double>> all;
        for (const auto& [op, buf] : nlSamples) {
            all.insert(all.end(), buf.begin(), buf.end());
        }
        nlGlobalFit = nlFitCurve(all, nlMinFitSamples);
    }

    nlLastSnap = snaps;
}

StateAwareScheduler::NlFit StateAwareScheduler::nlFitCurve(
  const std::vector<std::pair<double, double>>& samples,
  int minSamples)
{
    NlFit fit;
    if (static_cast<int>(samples.size()) < minSamples) {
        return fit;
    }
    // r(p) = b·(1 - e^{-kp}) is linear in b for fixed k, so grid-search k in
    // log space and solve b in closed form (least squares through the
    // implicit (0,0) pre-fit point).
    constexpr int kSteps = 40;
    constexpr double kMin = 0.01;
    constexpr double kMax = 5.0;
    double bestSse = std::numeric_limits<double>::max();
    for (int i = 0; i < kSteps; ++i) {
        double k = kMin * std::pow(kMax / kMin,
                                   static_cast<double>(i) / (kSteps - 1));
        double num = 0.0;
        double den = 0.0;
        for (const auto& [p, r] : samples) {
            double x = 1.0 - std::exp(-k * p);
            num += r * x;
            den += x * x;
        }
        if (den <= 0.0) {
            continue;
        }
        double b = std::clamp(num / den, 0.0, nlMaxOverheadRatio);
        if (b <= 0.0) {
            continue;
        }
        double sse = 0.0;
        for (const auto& [p, r] : samples) {
            double e = b * (1.0 - std::exp(-k * p)) - r;
            sse += e * e;
        }
        if (sse < bestSse) {
            bestSse = sse;
            fit.k = k;
            fit.b = b;
            fit.valid = true;
        }
    }
    return fit;
}

double StateAwareScheduler::nlPredictR(const std::string& op, double p) const
{
    if (p <= 0.0) {
        return 0.0;
    }
    const NlFit* f = nullptr;
    auto it = nlFits.find(op);
    if (it != nlFits.end() && it->second.valid) {
        f = &it->second;
    } else if (nlGlobalFit.valid) {
        f = &nlGlobalFit;
    }
    if (f == nullptr) {
        // Cold start: fall back to the prior curve until a fit is valid.
        return std::clamp(nlPriorB * (1.0 - std::exp(-nlPriorK * p)),
                          0.0,
                          nlMaxOverheadRatio);
    }
    return std::clamp(
      f->b * (1.0 - std::exp(-f->k * p)), 0.0, nlMaxOverheadRatio);
}

std::map<std::string, std::map<std::string, int>>
StateAwareScheduler::softAffinityPlace(
  const HostMap& hostMap,
  const std::vector<std::pair<std::string, int>>& orderedTargets)
{
    constexpr double EPS = 1e-9;

    std::map<std::string, int> slotsOf;
    std::map<std::string, int> used;
    for (const auto& [ip, host] : hostMap) {
        slotsOf[ip] = nlHostCapacity(host->slots);
        used[ip] = 0;
    }

    // Upstream edge index: op -> [(source op, chained weight)].
    std::map<std::string, std::vector<std::pair<std::string, int>>> upEdges;
    for (const auto& e : application->getConnectionsWithWeight()) {
        if (e.weight > 0) {
            upEdges[e.output].emplace_back(e.input, e.weight);
        }
    }

    std::map<std::string, std::map<std::string, int>> placement;
    long totalUsed = 0;
    bool warnedOvercommit = false;

    for (const auto& [op, n] : orderedTargets) {
        // S[ip]: data volume the upstream instances on ip send towards this
        // operator (edge weight split by the upstream's instance fractions).
        // Paper eq (9).
        std::map<std::string, double> S;
        auto ueIt = upEdges.find(op);
        if (ueIt != upEdges.end()) {
            for (const auto& [src, w] : ueIt->second) {
                auto pit = placement.find(src);
                if (pit == placement.end()) {
                    continue;
                }
                long nSrc = 0;
                for (const auto& [ip, c] : pit->second) {
                    nSrc += c;
                }
                if (nSrc <= 0) {
                    continue;
                }
                for (const auto& [ip, c] : pit->second) {
                    S[ip] += static_cast<double>(w) * c / nSrc;
                }
            }
        }
        double sumSInit = 0.0;
        for (const auto& [ip, v] : S) {
            sumSInit += v;
        }
        // Eq (11): every placed instance "consumes" S_avg of affinity volume.
        double sAvg = n > 0 ? sumSInit / n : 0.0;

        auto& B = placement[op];
        for (int i = 0; i < n; ++i) {
            double curSum = 0.0;
            for (const auto& [ip, v] : S) {
                curSum += v;
            }
            double denom = curSum - sAvg; // eq (10) denominator

            std::string best;
            double bestScore = std::numeric_limits<double>::lowest();
            for (const auto& [ip, cap] : slotsOf) {
                double data = 0.0;
                auto sit = S.find(ip);
                if (sit != S.end()) {
                    if (denom > EPS) {
                        data = (sit->second - sAvg) / denom; // eq (10)
                    } else if (curSum > EPS) {
                        data = std::max(0.0, sit->second) / curSum; // eq (9)
                    }
                }
                double balance =
                  totalUsed > 0
                    ? 1.0 - static_cast<double>(used[ip]) / totalUsed
                    : 1.0; // eq (12)
                double score = softAffinityWs * data + softAffinityWb * balance;
                // Full nodes only win when every node is full (overcommit).
                if (used[ip] >= cap) {
                    score -= 1e6;
                }
                if (best.empty() || score > bestScore) {
                    best = ip;
                    bestScore = score;
                }
            }
            if (bestScore < -1e5 && !warnedOvercommit) {
                SPDLOG_WARN("Soft affinity: all hosts full, overcommitting "
                            "instances beyond slot capacity");
                warnedOvercommit = true;
            }
            B[best]++;
            used[best]++;
            totalUsed++;
            auto sit = S.find(best);
            if (sit != S.end()) {
                sit->second -= sAvg; // paper's dynamic update after eq (10)
            }
        }
    }
    return placement;
}

StateAwareScheduler::NlSizing StateAwareScheduler::nlComputeSizing(
  const HostMap& hostMap,
  const faabric::planner::ApplicationMetrics* metrics)
{
    NlSizing sizing;
    if (!application) {
        return sizing;
    }

    //--------------------------------------------------------------------------
    // 1. Ingest fresh overhead samples and refresh the r(p) fits.
    //--------------------------------------------------------------------------
    std::map<std::string, faabric::planner::InstanceMetrics::Snapshot> snaps;
    faabric::planner::ApplicationMetrics::ScalingSignals signals;
    if (metrics != nullptr) {
        snaps = metrics->getInstanceLifecycleSnapshots();
        nlCollectSamples(snaps);
        signals = metrics->getScalingSignals(kChainedCostWindowSec);
    }

    //--------------------------------------------------------------------------
    // 2. Per-operator exec time (count-weighted cumulative average across the
    //    operator's instances), falling back to the cluster average.
    //--------------------------------------------------------------------------
    std::map<std::string, double> teNum;
    std::map<std::string, long> teDen;
    for (const auto& [inst, s] : snaps) {
        auto pos = inst.rfind('_');
        if (pos == std::string::npos || s.count <= 0 ||
            s.workerExecTime <= 0.0) {
            continue;
        }
        std::string op = inst.substr(0, pos);
        teNum[op] += s.workerExecTime * static_cast<double>(s.count);
        teDen[op] += s.count;
    }

    //--------------------------------------------------------------------------
    // 3. Per-operator demand (records/s): input rate scaled to total DAG
    //    processing, split by processedTuples share (same derivation as the
    //    capacity packer).
    //--------------------------------------------------------------------------
    auto& nodes = application->getNodes();
    double totalTuples = 0.0;
    double inputTuples = 0.0;
    for (const auto& [name, node] : nodes) {
        totalTuples +=
          static_cast<double>(std::max<long>(1, node->processedTuples));
    }
    for (const auto& inName : application->getInputNodes()) {
        auto it = nodes.find(inName);
        if (it != nodes.end()) {
            inputTuples += static_cast<double>(
              std::max<long>(1, it->second->processedTuples));
        }
    }
    double totalLoad = signals.avgInputRate;
    if (inputTuples > 0.0) {
        totalLoad = signals.avgInputRate * (totalTuples / inputTuples);
    }

    // Per-worker executor capacity: max_executors when configured (one
    // executor = one CPU), otherwise the host's reported slots.
    long totalCapacity = 0;
    for (const auto& [ip, host] : hostMap) {
        totalCapacity += nlHostCapacity(host->slots);
    }

    bool warm = signals.avgInputRate > 0.0;

    //--------------------------------------------------------------------------
    // 4. Target parallelism per operator: smallest p with
    //    p · c · (1 - r(p)) · headroom ≥ rate_o  (the paper's n* = n/(1-r)
    //    solved as a search, since capacity is monotone in p). Per-instance
    //    capacity c = nlCpuBudgetPerExecutorUs/t_e in records/s (one executor
    //    = one CPU, per the paper's experimental setup). The demand is NOT
    //    capped by cluster capacity — when it exceeds the available
    //    executors, softAffinityPlace overcommits beyond each worker's
    //    capacity.
    //--------------------------------------------------------------------------
    std::map<std::string, int>& target = sizing.target;
    for (const auto& [name, node] : nodes) {
        long p = 1;
        if (warm) {
            double te = teDen.count(name) && teDen[name] > 0
                          ? teNum[name] / teDen[name]
                          : signals.avgExecTime;
            double share =
              static_cast<double>(std::max<long>(1, node->processedTuples)) /
              totalTuples;
            double rate = totalLoad * share;
            if (te > 0.0 && rate > 0.0) {
                double cInst = nlCpuBudgetPerExecutorUs / te; // records/s
                // r(p) <= nlMaxOverheadRatio bounds the smallest satisfying
                // p by the demand at worst-case overhead.
                long pMax = static_cast<long>(std::ceil(
                              rate / (cInst * (1.0 - nlMaxOverheadRatio) *
                                      capacityHeadroom))) +
                            1;
                for (; p < pMax; ++p) {
                    double capEff = p * cInst * (1.0 - nlPredictR(name, p)) *
                                    capacityHeadroom;
                    if (capEff >= rate) {
                        break;
                    }
                }
            }
        }
        target[name] = static_cast<int>(std::max<long>(1, p));
    }

    for (const auto& [op, n] : target) {
        sizing.plannedInstances += n;
    }
    sizing.totalCapacity = totalCapacity;
    return sizing;
}

void StateAwareScheduler::rescheduleAppNonlinear(
  const HostMap& hostMap,
  const faabric::planner::ApplicationMetrics* metrics)
{
    SPDLOG_INFO("Rescheduling the application in Non-linear AutoTuning mode "
                "(mode 4)");
    if (!application || hostMap.empty()) {
        SPDLOG_WARN("Non-linear mode: no application or empty host map");
        return;
    }

    //--------------------------------------------------------------------------
    // 1-4. Refit r(p) and solve the per-operator instance demand.
    //--------------------------------------------------------------------------
    auto sizing = nlComputeSizing(hostMap, metrics);
    const auto& target = sizing.target;
    const long planned = sizing.plannedInstances;
    const long totalCapacity = sizing.totalCapacity;
    bool saturated = planned > totalCapacity;

    //--------------------------------------------------------------------------
    // 5. Topological order (upstream first, so Data_N sees placed sources),
    //    then soft-affinity placement.
    //--------------------------------------------------------------------------
    auto& nodes = application->getNodes();
    std::vector<std::pair<std::string, int>> orderedTargets;
    {
        std::set<std::string> vis;
        std::vector<std::string> post;
        const auto& conns = application->getConnections();
        std::function<void(const std::string&)> dfs =
          [&](const std::string& n) {
              vis.insert(n);
              auto cit = conns.find(n);
              if (cit != conns.end()) {
                  for (const auto& s : cit->second) {
                      if (!vis.count(s)) {
                          dfs(s);
                      }
                  }
              }
              post.push_back(n);
          };
        for (const auto& in : application->getInputNodes()) {
            if (!vis.count(in)) {
                dfs(in);
            }
        }
        for (const auto& [name, node] : nodes) {
            if (!vis.count(name)) {
                dfs(name);
            }
        }
        for (auto it = post.rbegin(); it != post.rend(); ++it) {
            if (target.count(*it)) {
                orderedTargets.emplace_back(*it, target.at(*it));
            }
        }
    }

    auto placement = softAffinityPlace(hostMap, orderedTargets);

    //--------------------------------------------------------------------------
    // 6. Emit one single-node group per operator (Binpack commit shape) and
    //    commit through the shared tail.
    //--------------------------------------------------------------------------
    std::vector<NodeGroup> groups;
    std::vector<std::map<std::string, double>> groupAllocations;
    auto topo = application->getNodesDFSOrder();
    for (const auto& [name, node] : topo) {
        std::map<std::string, double> alloc;
        auto pit = placement.find(name);
        int n = target.count(name) ? target.at(name) : 1;
        if (pit != placement.end() && n > 0) {
            for (const auto& [ip, c] : pit->second) {
                if (c > 0) {
                    alloc[ip] = static_cast<double>(c) / n;
                }
            }
        }
        if (alloc.empty()) {
            alloc[hostMap.begin()->first] = 1.0;
        }
        // With single-node groups reqResource only matters for the intra-group
        // scale factor (=1); the instance count is its natural value here.
        node->reqResource = static_cast<double>(n);
        groups.push_back({ { node }, NONE_STRING });
        groupAllocations.push_back(alloc);
    }

    commitGroupAllocations(groups, groupAllocations);

    // Remember the parallelism the next sampling interval runs with.
    nlLastParallelism = target;

    std::stringstream ss;
    for (const auto& [op, n] : target) {
        ss << op << "=" << n << " (r=" << nlPredictR(op, n) << ") ";
    }
    SPDLOG_INFO("Non-linear mode: total instances {}/{} executor capacity{} "
                "-> {}",
                planned,
                totalCapacity,
                saturated ? " [OVERCOMMITTED]" : "",
                ss.str());
}

void StateAwareScheduler::rescheduleAppFaaSFlow(const HostMap& hostMap)
{
    SPDLOG_INFO("Rescheduling the application in FaaSFlow Mode");

    //--------------------------------------------------------------------------
    // 2. Assign groups to nodes Randomly
    //--------------------------------------------------------------------------

    auto [groups, groupAllocations, workerRemaining] =
      groupNodesGreedily(hostMap);

    {
        std::stringstream ss;
        for (size_t i = 0; i < groups.size(); ++i) {
            const auto& [nodes, partition] = groups[i];

            if (i > 0) {
                ss << "; ";
            }

            ss << "Group " << i << "(partition=\"" << partition << "\"): [";

            bool first = true;
            for (const auto& nodePtr : nodes) {
                if (!first)
                    ss << ", ";
                ss << nodePtr->name;
                first = false;
            }
            ss << "]";
        }

        SPDLOG_INFO("All groups:\n {}", ss.str());
    }

    // --------------------------------------------------------------------------
    // 3. Allocate the unused workers to the groups.
    //---------------------------------------------------------------------------
    for (const auto& [ip, host] : hostMap) {
        // Skip workers that have already been assigned some workload.
        // We are only interested in workers that are completely free.
        if (workerRemaining.at(ip) != 1.0) {
            continue;
        }

        // Find the group with the most nodes. This will be our target.
        int targetIdx = -1;
        double maxResource = std::numeric_limits<double>::lowest();
        for (int i = 0; i < groupAllocations.size(); ++i) {
            const auto& groupAllocation = groupAllocations[i];
            for (const auto& [workerIp, resource] : groupAllocation) {
                if (resource >= maxResource) {
                    maxResource = resource;
                    targetIdx = i;
                }
            }
        }

        if (targetIdx != -1) {
            // Update the groupAllocations and workerRemaining.
            double totalResource = 0;
            for (const auto& [_, resource] : groupAllocations[targetIdx]) {
                totalResource += resource;
            }
            groupAllocations[targetIdx][ip] = 0.0;
            double newEvenShare =
              totalResource / groupAllocations[targetIdx].size();

            for (auto& [workerIp, allocatedResource] :
                 groupAllocations[targetIdx]) {
                workerRemaining[workerIp] += allocatedResource;
                // Then, assign the new even share and deduct it
                allocatedResource = newEvenShare;
                workerRemaining[workerIp] -= newEvenShare;
            }
        }
    }

    //--------------------------------------------------------------------------
    // 4. Arrange the states accordingly.
    //--------------------------------------------------------------------------
    std::map<std::string, std::string> newStateHost;
    std::map<std::string, int> newFunctionParallelism;
    // MAP <USER_FUNC_PARALLELISM, MAP<IP, proportion>>
    std::map<std::string, std::map<std::string, double>> newStatelessReqWeight;
    // MAP <USER_FUNC, MAP<PARALLELISM_IDX, proportion>>
    std::map<std::string, std::map<int, double>> newParStateReqWeight;

    for (size_t groupIndex = 0; groupIndex < groups.size(); ++groupIndex) {
        const auto& group = std::get<0>(groups[groupIndex]);
        auto groupAllocation = groupAllocations[groupIndex];

        double groupResource = 0;
        for (const auto& node : group) {
            groupResource += node->reqResource;
        }

        for (const auto& node : group) {
            std::string userFunc = node->name;
            if (node->type == STATELESS) {
                // STATELESS: Assign it to all workers evenly.
                double nodeReqResource = node->reqResource;
                double scale = nodeReqResource / groupResource;
                std::map<std::string, double> nodeAllocation;
                for (const auto& [ip, groupWeight] : groupAllocation) {
                    double nodeAlloc = groupWeight * scale;
                    if (nodeAlloc > 0) {
                        nodeAllocation[ip] = nodeAlloc;
                    }
                }
                newStatelessReqWeight[userFunc + "_0"] = nodeAllocation;
            } else if (node->type == PARTITIONED_STATEFUL) {
                // P_STATEFUL: Assign it to all workers evenly.
                int index = 0;
                newFunctionParallelism[userFunc] = groupAllocation.size();
                double nodeReqResource = node->reqResource;
                double scale = nodeReqResource / groupResource;
                for (const auto& [ip, groupWeight] : groupAllocation) {
                    std::string userFuncPar =
                      userFunc + "_" + std::to_string(index);
                    newParStateReqWeight[userFunc][index] = groupWeight * scale;
                    newStateHost[userFuncPar] = ip;
                    index++;
                }
            } else if (node->type == STATEFUL) {
                // STATEFUL: we assign it to workers with round-robin.
                int para = node->parallelism;
                newFunctionParallelism[userFunc] = para;
                for (int i = 0; i < para; ++i) {
                    int workerRB = i % groupAllocation.size();
                    std::string worker =
                      faabric::util::getNthKey(groupAllocation, workerRB);
                    newStateHost[userFunc + "_" + std::to_string(i)] = worker;
                }
            }
        }
    }

    //--------------------------------------------------------------------------
    // 5. Build the scheduledOperatorsMap.
    //--------------------------------------------------------------------------

    // Update the state host and parallelism info.
    stateHost = newStateHost;
    functionParallelism = newFunctionParallelism;

    // Build the scheduledOperatorsMap
    scheduledOperatorsMap.clear();
    for (int groupId = 0; groupId < groups.size(); ++groupId) {
        auto grpMap =
          buildScheduledOperatorsForGroup(groupId,
                                          std::get<0>(groups[groupId]),
                                          {},
                                          newStatelessReqWeight,
                                          newParStateReqWeight);
        scheduledOperatorsMap.insert(grpMap.begin(), grpMap.end());
    }

    // Init the runtime summary.
    runtimeSummary.initScheduledOperators(
      *application, scheduledOperatorsMap, true, scheduleMode);

    // Initialize the State Information for stateful and partitioned stateful
    // operators.
    stateHashRing.clear();

    redis::Redis& redis = redis::Redis::getState();
    redis.flushAll();
    for (const auto& [stateName, ip] : stateHost) {
        registerStateToRedis(stateName, ip);
    }

    for (const auto& [userFunction, partitionBy] : statePartitionBy) {
        if (!functionParallelism.contains(userFunction)) {
            SPDLOG_ERROR("Function {} has no parallelism", userFunction);
            throw std::runtime_error("Function parallelism not found");
        }
        auto weightDist = newParStateReqWeight[userFunction];
        stateHashRing[userFunction] =
          std::make_shared<faabric::util::ConsistentHashRing>(weightDist);
    }

    printScheduleInfomation();
}

int StateAwareScheduler::faasFlowScaledHostCount(
  const faabric::planner::ApplicationMetrics* metrics,
  int numHosts)
{
    int64_t nowUs = faabric::util::getGlobalClock().epochMicros();
    int previous = faasFlowHostsInUse;
    if (previous <= 0) {
        faasFlowHostsInUse = 1;
        faasFlowScaleStartUs = nowUs;
        SPDLOG_INFO("FaaSFlow scaling: first partition, on 1 worker");
        return 1;
    }
    int count = previous;
    if (metrics != nullptr &&
        nowUs - faasFlowScaleStartUs >=
          faasFlowScaleGraceSec.load(std::memory_order_relaxed) * 1e6) {
        auto signals = metrics->getScalingSignals(kFaaSFlowScaleWindowSec);
        double input = signals.avgInputRate;
        double done = signals.avgThroughput;
        if (done > 0 && input > (1.0 + kFaaSFlowScaleMargin) * done) {
            count = static_cast<int>(
              std::ceil(static_cast<double>(previous) * input / done));
        }
        count = std::clamp(count, 1, std::max(1, numHosts));
        SPDLOG_INFO("FaaSFlow scaling: input {:.1f}/s against throughput "
                    "{:.1f}/s over the last {} s on {} workers: {} workers",
                    input,
                    done,
                    kFaaSFlowScaleWindowSec,
                    previous,
                    count);
    }
    faasFlowHostsInUse = count;
    return count;
}

void StateAwareScheduler::rescheduleAppFaaSFlowAdaptive(
  const HostMap& hostMap,
  const faabric::planner::ApplicationMetrics* metrics)
{
    SPDLOG_INFO("Rescheduling the application in FaaSFlow Adaptive Mode");

    const int numHosts = static_cast<int>(hostMap.size());

    double avgInputRate = 0.0;
    if (metrics) {
        auto signals = metrics->getScalingSignals(3);
        avgInputRate = signals.avgInputRate;
        SPDLOG_INFO("Adaptive: avgInputRate(3s)={:.1f}", avgInputRate);
    }

    int usedHostCount = numHosts;
    if (faasFlowAdaptiveHosts == 2) {
        usedHostCount = faasFlowScaledHostCount(metrics, numHosts);
    } else if (metrics && faasFlowAdaptiveHosts == 1) {
        usedHostCount =
          metrics->computeAdaptiveHostCount(avgInputRate, numHosts);
    }
    SPDLOG_INFO("Adaptive: usedHostCount={}", usedHostCount);

    // Distribute reqResource proportionally to each operator's processedTuples.
    // Always when scaled with the load: the resources quantiseResources gave
    // are for every worker, far more than the few it may start on.
    if (avgInputRate > 0.0 || faasFlowAdaptiveHosts == 2) {
        double totalRequired = static_cast<double>(usedHostCount);
        double totalProcessed = 0.0;
        for (const auto& [name, node] : application->getNodes())
            totalProcessed +=
              static_cast<double>(std::max(1L, node->processedTuples));
        for (auto& [name, node] : application->getNodes()) {
            double frac =
              static_cast<double>(std::max(1L, node->processedTuples)) /
              totalProcessed;
            node->reqResource = frac * totalRequired;
        }
    }

    //--------------------------------------------------------------------------
    // Step 3: Build a limited host map with only usedHostCount workers.
    //--------------------------------------------------------------------------
    HostMap limitedHostMap;
    {
        int cnt = 0;
        for (const auto& [ip, host] : hostMap) {
            if (cnt >= usedHostCount)
                break;
            limitedHostMap[ip] = host;
            ++cnt;
        }
    }

    //--------------------------------------------------------------------------
    // Step 4: Greedy grouping on the limited host map.
    //--------------------------------------------------------------------------
    auto [groups, groupAllocations, workerRemaining] =
      groupNodesGreedily(limitedHostMap);

    {
        std::stringstream ss;
        for (size_t i = 0; i < groups.size(); ++i) {
            const auto& [nodes, partition] = groups[i];
            if (i > 0)
                ss << "; ";
            ss << "Group " << i << "(partition=\"" << partition << "\"): [";
            bool first = true;
            for (const auto& nodePtr : nodes) {
                if (!first)
                    ss << ", ";
                ss << nodePtr->name;
                first = false;
            }
            ss << "]";
        }
        SPDLOG_INFO("Adaptive groups:\n {}", ss.str());
    }

    //--------------------------------------------------------------------------
    // Step 5: Allocate any unused workers (within limitedHostMap) to groups.
    //--------------------------------------------------------------------------
    for (const auto& [ip, host] : limitedHostMap) {
        if (workerRemaining.at(ip) != 1.0)
            continue;

        int targetIdx = -1;
        double maxResource = std::numeric_limits<double>::lowest();
        for (int i = 0; i < static_cast<int>(groupAllocations.size()); ++i) {
            for (const auto& [workerIp, resource] : groupAllocations[i]) {
                if (resource >= maxResource) {
                    maxResource = resource;
                    targetIdx = i;
                }
            }
        }

        if (targetIdx != -1) {
            double totalResource = 0;
            for (const auto& [_, resource] : groupAllocations[targetIdx])
                totalResource += resource;
            groupAllocations[targetIdx][ip] = 0.0;
            double newEvenShare =
              totalResource / groupAllocations[targetIdx].size();
            for (auto& [workerIp, allocatedResource] :
                 groupAllocations[targetIdx]) {
                workerRemaining[workerIp] += allocatedResource;
                allocatedResource = newEvenShare;
                workerRemaining[workerIp] -= newEvenShare;
            }
        }
    }

    //--------------------------------------------------------------------------
    // Step 6: Arrange states.
    //--------------------------------------------------------------------------
    std::map<std::string, std::string> newStateHost;
    std::map<std::string, int> newFunctionParallelism;
    std::map<std::string, std::map<std::string, double>> newStatelessReqWeight;
    std::map<std::string, std::map<int, double>> newParStateReqWeight;

    for (size_t groupIndex = 0; groupIndex < groups.size(); ++groupIndex) {
        const auto& group = std::get<0>(groups[groupIndex]);
        auto groupAllocation = groupAllocations[groupIndex];

        double groupResource = 0;
        for (const auto& node : group)
            groupResource += node->reqResource;

        for (const auto& node : group) {
            std::string userFunc = node->name;
            if (node->type == STATELESS) {
                double scale = node->reqResource / groupResource;
                std::map<std::string, double> nodeAllocation;
                for (const auto& [ip, groupWeight] : groupAllocation) {
                    double nodeAlloc = groupWeight * scale;
                    if (nodeAlloc > 0)
                        nodeAllocation[ip] = nodeAlloc;
                }
                newStatelessReqWeight[userFunc + "_0"] = nodeAllocation;
            } else if (node->type == PARTITIONED_STATEFUL) {
                int index = 0;
                newFunctionParallelism[userFunc] = groupAllocation.size();
                double scale = node->reqResource / groupResource;
                for (const auto& [ip, groupWeight] : groupAllocation) {
                    std::string userFuncPar =
                      userFunc + "_" + std::to_string(index);
                    newParStateReqWeight[userFunc][index] = groupWeight * scale;
                    newStateHost[userFuncPar] = ip;
                    ++index;
                }
            } else if (node->type == STATEFUL) {
                int para = node->parallelism;
                newFunctionParallelism[userFunc] = para;
                for (int i = 0; i < para; ++i) {
                    int workerRB = i % groupAllocation.size();
                    std::string worker =
                      faabric::util::getNthKey(groupAllocation, workerRB);
                    newStateHost[userFunc + "_" + std::to_string(i)] = worker;
                }
            }
        }
    }

    //--------------------------------------------------------------------------
    // Step 7: Build scheduledOperatorsMap and commit.
    //--------------------------------------------------------------------------
    stateHost = newStateHost;
    functionParallelism = newFunctionParallelism;

    scheduledOperatorsMap.clear();
    for (int groupId = 0; groupId < static_cast<int>(groups.size());
         ++groupId) {
        auto grpMap =
          buildScheduledOperatorsForGroup(groupId,
                                          std::get<0>(groups[groupId]),
                                          {},
                                          newStatelessReqWeight,
                                          newParStateReqWeight);
        scheduledOperatorsMap.insert(grpMap.begin(), grpMap.end());
    }

    runtimeSummary.initScheduledOperators(
      *application, scheduledOperatorsMap, true, scheduleMode);

    stateHashRing.clear();

    redis::Redis& redis = redis::Redis::getState();
    redis.flushAll();
    for (const auto& [stateName, ip] : stateHost)
        registerStateToRedis(stateName, ip);

    for (const auto& [userFunction, partitionBy] : statePartitionBy) {
        if (functionParallelism.find(userFunction) ==
            functionParallelism.end()) {
            SPDLOG_ERROR("Function {} has no parallelism", userFunction);
            throw std::runtime_error("Function parallelism not found");
        }
        auto weightDist = newParStateReqWeight[userFunction];
        stateHashRing[userFunction] =
          std::make_shared<faabric::util::ConsistentHashRing>(weightDist);
    }

    printScheduleInfomation();
}

//--------------------------------------------------------------------------
// CLAST-placement hybrid: worker count from mode 3 / 4, layout from mode 0.
//--------------------------------------------------------------------------

void StateAwareScheduler::rescheduleAppClastPlacement(
  const HostMap& hostMap,
  const faabric::planner::ApplicationMetrics* metrics,
  const faabric::planner::ApplicationMetrics::ScalingSignals* signals,
  double chainedCostCoeff)
{
    const int numHosts = static_cast<int>(hostMap.size());
    if (!application || numHosts == 0) {
        SPDLOG_WARN("CLAST placement: no application or empty host map");
        return;
    }

    //--------------------------------------------------------------------------
    // 1. Ask the base mode how many workers it thinks the application needs.
    //    This is the ONLY thing taken from mode 3 / 4 here.
    //--------------------------------------------------------------------------
    int targetHosts = numHosts;
    if (scheduleMode == 3) {
        double avgInputRate = 0.0;
        if (metrics != nullptr) {
            avgInputRate = metrics->getScalingSignals(3).avgInputRate;
            targetHosts =
              metrics->computeAdaptiveHostCount(avgInputRate, numHosts);
        }
        SPDLOG_INFO("CLAST placement (mode 3 sizing): avgInputRate(3s)={:.1f} "
                    "-> {} workers",
                    avgInputRate,
                    targetHosts);
    } else if (scheduleMode == 4) {
        // Same sizing rescheduleAppNonlinear runs on: Σ n*_o instances folded
        // to a host count by the per-worker executor capacity (1 executor =
        // 1 CPU). Running it here also keeps the r(p) fitting loop alive,
        // since nlComputeSizing ingests this interval's overhead samples.
        auto sizing = nlComputeSizing(hostMap, metrics);
        double capPerHost = 0.0;
        if (numHosts > 0 && sizing.totalCapacity > 0) {
            capPerHost =
              static_cast<double>(sizing.totalCapacity) / numHosts;
        }
        if (capPerHost > 0.0 && sizing.plannedInstances > 0) {
            targetHosts = static_cast<int>(std::ceil(
              static_cast<double>(sizing.plannedInstances) / capPerHost));
        }
        SPDLOG_INFO("CLAST placement (mode 4 sizing): {} instances / {:.1f} "
                    "per worker -> {} workers",
                    sizing.plannedInstances,
                    capPerHost,
                    targetHosts);
        // Remember the parallelism the next sampling interval is tagged with,
        // exactly as rescheduleAppNonlinear does.
        nlLastParallelism = sizing.target;
    }
    targetHosts = std::clamp(targetHosts, 1, numHosts);

    //--------------------------------------------------------------------------
    // 2. Restrict the packer to that many workers. groupNodesCapacity opens
    //    workers on demand and cannot be told "use N"; bounding its host set at
    //    N makes its saturation binary search solve the dual problem instead —
    //    the largest input rate whose placement fits in N workers — and place
    //    the operators at that rate.
    //--------------------------------------------------------------------------
    HostMap limitedHostMap;
    {
        int cnt = 0;
        for (const auto& [ip, host] : hostMap) {
            if (cnt >= targetHosts) {
                break;
            }
            limitedHostMap[ip] = host;
            ++cnt;
        }
    }

    // Re-quantise with the mode-0 weighting (chained calls priced by
    // chainedCostCoeff) over the restricted worker set: rescheduleApp()
    // quantised for the base mode and the full host map.
    application->quantiseResources(
      limitedHostMap.size(), 0, chainedCostCoeff);

    SPDLOG_INFO("CLAST placement: laying out the application on {}/{} workers "
                "with the mode-0 capacity packer",
                limitedHostMap.size(),
                numHosts);

    rescheduleAppBinpack(limitedHostMap, signals);
}

void StateAwareScheduler::rescheduleAppStepConf(const HostMap& hostMap)
{
    SPDLOG_INFO("Rescheduling the application in StepConf Mode");

    // DoP is already set by quantiseResources(): di ∝ αi (same as Binpack).

    //--------------------------------------------------------------------------
    // Step 1: Critical-path DP on the operator DAG.
    //   critWeight[v] = reqResource[v] + max(critWeight[pred] for pred of v)
    // We traverse in DFS topological order, which guarantees predecessors are
    // processed before any successor.
    //--------------------------------------------------------------------------
    auto appNodes = application->getNodesDFSOrder();

    std::map<std::string, double> critWeight;
    std::map<std::string, std::string> critPred;

    for (const auto& [nodeName, node] : appNodes) {
        double maxPredW = 0.0;
        std::string bestPred;
        for (const auto& predNode : application->getSource(nodeName)) {
            auto it = critWeight.find(predNode->name);
            if (it != critWeight.end() && it->second > maxPredW) {
                maxPredW = it->second;
                bestPred = predNode->name;
            }
        }
        critWeight[nodeName] = node->reqResource + maxPredW;
        critPred[nodeName] = bestPred;
    }

    // Find the sink with the maximum critical weight.
    std::string sinkName;
    double maxCrit = -1.0;
    for (const auto& [name, w] : critWeight) {
        if (w > maxCrit) {
            maxCrit = w;
            sinkName = name;
        }
    }

    // Reconstruct critical path (sink → source, stored in reverse so we can
    // mark members quickly with a set).
    std::unordered_set<std::string> critSet;
    {
        std::string cur = sinkName;
        while (!cur.empty()) {
            critSet.insert(cur);
            cur = critPred.count(cur) ? critPred.at(cur) : "";
        }
    }

    SPDLOG_INFO("StepConf: critical path length={:.3f}, {} nodes",
                maxCrit,
                critSet.size());

    //--------------------------------------------------------------------------
    // Step 2: Reorder operators — critical path first, then the rest.
    //   Both sub-lists maintain their original DFS topological order.
    //--------------------------------------------------------------------------
    std::vector<std::pair<std::string, std::shared_ptr<Node>>> orderedNodes;
    orderedNodes.reserve(appNodes.size());

    // Pass 1: critical path nodes in topo order.
    for (const auto& [name, node] : appNodes) {
        if (critSet.count(name))
            orderedNodes.emplace_back(name, node);
    }
    // Pass 2: non-critical nodes in topo order.
    for (const auto& [name, node] : appNodes) {
        if (!critSet.count(name))
            orderedNodes.emplace_back(name, node);
    }

    //--------------------------------------------------------------------------
    // Step 3: Sequential bin-packing in critical-path-first order.
    //   Identical fill logic to groupNodesTopo(), but operating on
    //   orderedNodes.
    //--------------------------------------------------------------------------
    std::vector<NodeGroup> groups;
    std::vector<std::map<std::string, double>> groupAllocations;
    std::map<std::string, double> workerRemaining;

    for (const auto& [ip, host] : hostMap)
        workerRemaining[ip] = 1.0;

    auto it = hostMap.begin();
    const double TOLERANCE = 1e-9;

    for (const auto& [nodeName, node] : orderedNodes) {
        std::map<std::string, double> currentNodeAllocation;
        double remainReq = node->reqResource;

        while (remainReq > TOLERANCE) {
            if (it == hostMap.end()) {
                // Floating-point dust: absorb into the last host.
                std::string lastIp = hostMap.rbegin()->first;
                SPDLOG_WARN(
                  "StepConf: FP drift {:.2e} -> {}", remainReq, lastIp);
                currentNodeAllocation[lastIp] += remainReq;
                workerRemaining[lastIp] -= remainReq;
                remainReq = 0.0;
                continue;
            }
            std::string ip = it->first;
            double avail = workerRemaining[ip];
            if (avail > TOLERANCE) {
                if (avail >= remainReq) {
                    currentNodeAllocation[ip] += remainReq;
                    workerRemaining[ip] -= remainReq;
                    remainReq = 0.0;
                } else {
                    currentNodeAllocation[ip] += avail;
                    remainReq -= avail;
                    workerRemaining[ip] = 0.0;
                    ++it;
                }
            } else {
                ++it;
            }
        }
        groups.push_back({ { node }, NONE_STRING });
        groupAllocations.push_back(currentNodeAllocation);
    }

    //--------------------------------------------------------------------------
    // Step 4: Assign state hosts (same logic as rescheduleAppBinpack Step 2).
    //--------------------------------------------------------------------------
    std::map<std::string, std::string> newStateHost;
    std::map<std::string, int> newFunctionParallelism;
    std::map<std::string, std::map<std::string, double>> newStatelessReqWeight;
    std::map<std::string, std::map<int, double>> newParStateReqWeight;

    for (size_t gi = 0; gi < groups.size(); ++gi) {
        const auto& group = std::get<0>(groups[gi]);
        auto groupAllocation = groupAllocations[gi];

        double groupResource = 0;
        for (const auto& n : group)
            groupResource += n->reqResource;

        for (const auto& node : group) {
            std::string userFunc = node->name;
            if (node->type == STATELESS) {
                double nodeReqResource = node->reqResource;
                double scale = nodeReqResource / groupResource;
                std::map<std::string, double> nodeAllocation;
                for (const auto& [ip, groupWeight] : groupAllocation) {
                    double alloc = groupWeight * scale;
                    if (alloc > 0)
                        nodeAllocation[ip] = alloc;
                }
                newStatelessReqWeight[userFunc + "_0"] = nodeAllocation;
            } else if (node->type == PARTITIONED_STATEFUL) {
                int index = 0;
                newFunctionParallelism[userFunc] = groupAllocation.size();
                double nodeReqResource = node->reqResource;
                double scale = nodeReqResource / groupResource;
                for (const auto& [ip, groupWeight] : groupAllocation) {
                    std::string userFuncPar =
                      userFunc + "_" + std::to_string(index);
                    newParStateReqWeight[userFunc][index] = groupWeight * scale;
                    newStateHost[userFuncPar] = ip;
                    index++;
                }
            } else if (node->type == STATEFUL) {
                int para = node->parallelism;
                newFunctionParallelism[userFunc] = para;
                for (int i = 0; i < para; ++i) {
                    int workerRB = i % groupAllocation.size();
                    std::string worker =
                      faabric::util::getNthKey(groupAllocation, workerRB);
                    newStateHost[userFunc + "_" + std::to_string(i)] = worker;
                }
            }
        }
    }

    //--------------------------------------------------------------------------
    // Step 5: Greedy IP remapping per group to minimise state migration.
    //   Copied verbatim from rescheduleAppBinpack Step 3.
    //--------------------------------------------------------------------------
    for (size_t gi = 0; gi < groups.size(); ++gi) {
        const auto& groupAllocation = groupAllocations[gi];
        if (groupAllocation.size() <= 1)
            continue;

        std::set<std::string> ipSet;
        for (const auto& [ip, _] : groupAllocation)
            ipSet.insert(ip);

        std::map<std::string, std::map<std::string, int>> scoreMx;
        for (const auto& newIp : ipSet)
            for (const auto& oldIp : ipSet)
                scoreMx[newIp][oldIp] = 0;

        // Priority 1: stateful state locality (+1000 per partition match).
        for (const auto& [key, newIp] : newStateHost) {
            if (!ipSet.count(newIp))
                continue;
            auto sit = stateHost.find(key);
            if (sit != stateHost.end() && ipSet.count(sit->second))
                scoreMx[newIp][sit->second] += 1000;
        }

        // Priority 2: stateless operator locality.
        for (const auto& [funcPar, wMap] : newStatelessReqWeight) {
            bool inGroup =
              std::any_of(wMap.begin(), wMap.end(), [&ipSet](const auto& kv) {
                  return ipSet.count(kv.first) > 0;
              });
            if (!inGroup)
                continue;
            std::string func = funcPar.substr(0, funcPar.rfind('_'));
            auto sopIt = scheduledOperatorsMap.find(func);
            if (sopIt == scheduledOperatorsMap.end())
                continue;
            for (const auto& [newIp, newW] : wMap) {
                if (!ipSet.count(newIp))
                    continue;
                for (const auto& oldIp : ipSet) {
                    double oldW = 0;
                    auto wit = sopIt->second.weightDist.find(oldIp);
                    if (wit != sopIt->second.weightDist.end())
                        oldW = wit->second;
                    scoreMx[newIp][oldIp] +=
                      static_cast<int>(std::min(newW, oldW) * 10);
                }
            }
        }

        // Greedy bipartite matching.
        std::vector<std::tuple<int, std::string, std::string>> cands;
        cands.reserve(ipSet.size() * ipSet.size());
        for (const auto& newIp : ipSet)
            for (const auto& oldIp : ipSet)
                cands.emplace_back(scoreMx[newIp][oldIp], newIp, oldIp);
        std::sort(cands.rbegin(), cands.rend());

        std::map<std::string, std::string> ipRemap;
        std::set<std::string> freeNew = ipSet;
        std::set<std::string> freeOld = ipSet;
        for (const auto& [s, newIp, oldIp] : cands) {
            if (freeNew.count(newIp) && freeOld.count(oldIp)) {
                ipRemap[newIp] = oldIp;
                freeNew.erase(newIp);
                freeOld.erase(oldIp);
            }
        }
        for (const auto& nip : freeNew) {
            ipRemap[nip] = *freeOld.begin();
            freeOld.erase(freeOld.begin());
        }

        bool changed = false;
        for (const auto& [k, v] : ipRemap)
            if (k != v) {
                changed = true;
                break;
            }
        if (!changed)
            continue;

        for ([[maybe_unused]] const auto& [k, v] : ipRemap)
            SPDLOG_DEBUG("StepConf group {}: remap {} -> {}", gi, k, v);

        for (auto& [key, ip] : newStateHost)
            if (ipRemap.count(ip))
                ip = ipRemap.at(ip);

        for (auto& [funcPar, wMap] : newStatelessReqWeight) {
            bool inGroup =
              std::any_of(wMap.begin(), wMap.end(), [&ipSet](const auto& kv) {
                  return ipSet.count(kv.first);
              });
            if (!inGroup)
                continue;
            std::map<std::string, double> remapped;
            for (const auto& [ip, w] : wMap)
                remapped[ipRemap.count(ip) ? ipRemap.at(ip) : ip] = w;
            wMap = std::move(remapped);
        }
    }

    //--------------------------------------------------------------------------
    // Step 6: Commit and publish.
    //--------------------------------------------------------------------------
    stateHost = newStateHost;
    functionParallelism = newFunctionParallelism;

    scheduledOperatorsMap.clear();
    for (int gi = 0; gi < (int)groups.size(); ++gi) {
        auto grpMap = buildScheduledOperatorsForGroup(gi,
                                                      std::get<0>(groups[gi]),
                                                      {},
                                                      newStatelessReqWeight,
                                                      newParStateReqWeight);
        scheduledOperatorsMap.insert(grpMap.begin(), grpMap.end());
    }

    runtimeSummary.initScheduledOperators(
      *application, scheduledOperatorsMap, true, scheduleMode);

    stateHashRing.clear();
    redis::Redis& redis = redis::Redis::getState();
    redis.flushAll();
    for (const auto& [stateName, ip] : stateHost)
        registerStateToRedis(stateName, ip);

    for (const auto& [userFunction, partitionBy] : statePartitionBy) {
        if (!functionParallelism.count(userFunction)) {
            SPDLOG_ERROR("Function {} has no parallelism", userFunction);
            throw std::runtime_error("Function parallelism not found");
        }
        auto weightDist = newParStateReqWeight[userFunction];
        stateHashRing[userFunction] =
          std::make_shared<faabric::util::ConsistentHashRing>(weightDist);
    }

    printScheduleInfomation();
}

void StateAwareScheduler::printScheduleInfomation() const
{
    SPDLOG_INFO("Scheduler: Scheduled Operators Map:");
    printScheduledOperatorsMap(scheduledOperatorsMap);
    // 1) Function parallelism
    {
        std::ostringstream ss;
        bool first = true;
        for (const auto& [func, par] : functionParallelism) {
            if (!first)
                ss << ", ";
            first = false;
            ss << func << "=" << par;
        }
        SPDLOG_INFO("FunctionParallelism: {}", ss.str());
    }

    // 2) State host assignments
    {
        std::ostringstream ss;
        bool first = true;
        for (const auto& [funcPar, host] : stateHost) {
            if (!first)
                ss << ", ";
            first = false;
            ss << funcPar << "->" << host;
        }
        SPDLOG_INFO("StateHostMap: {}", ss.str());
    }

    {
        std::ostringstream ss;
        bool first = true;
        for (const auto& [func, partitionBy] : statePartitionBy) {
            if (!first)
                ss << ", ";
            first = false;
            ss << func << "->" << partitionBy;
        }
        SPDLOG_INFO("StatePartitionBy: {}", ss.str());
    }

    {
        std::ostringstream ss;
        bool first = true;
        for (const auto& [func, ring] : stateHashRing) {
            if (!first)
                ss << ", ";
            first = false;
            ss << func << "->(" << ring->nodeWeightsToString() << ")";
        }
        SPDLOG_INFO("stateHashRing: {}", ss.str());
    }
}

void StateAwareScheduler::runtimeDistTune(
  const std::map<std::string, std::map<std::string, int>>& observeDistMap)
{
    if (!runtimeReconfig) {
        return;
    }
    // We only schedule when the schedule mode is 5.
    if (scheduleMode != 5) {
        return;
    }
    runtimeSummary.requestDistTune(observeDistMap);
}

void StateAwareScheduler::setScheduleMode(int mode)
{
    pheromone = mode == ModePheromone;
    scheduleMode = pheromone ? ModeFlux : mode;
}

void StateAwareScheduler::setRuntimeReconfig(bool value)
{
    runtimeReconfig = value;
}

bool StateAwareScheduler::getRuntimeReconfig() const
{
    return runtimeReconfig;
}

void StateAwareScheduler::setAlpha(double value)
{
    runtimeSummary.setAlpha(value);
}

void StateAwareScheduler::resetScheduler()
{
    SPDLOG_INFO("Flushing state information");
    stateRbCounter.store(0);

    if (isplanner) {
        redis::Redis& redis = redis::Redis::getState();
        redis.flushAll();
    }
    functionParallelism.clear();
    counterTable.clear();
    scheduledOperatorsMap.clear();
    fluxInitialisedOps.clear();
    stateHost.clear();
    stateHostEpoch.clear();
    fluxRingShards.clear();
    fluxStaticWork.clear();
    fluxStaticPlaced.store(false, std::memory_order_release);
    faasprRate.clear();
    faasprLastPlanUs = 0;
    faasprLastPlacement.clear();
    faasFlowHostsInUse = 0;
    faasFlowScaleStartUs = 0;
    {
        std::lock_guard<std::mutex> lock(faasprBudgetMx);
        faasprBudget.clear();
    }
    {
        std::lock_guard<std::mutex> lock(fluxAssignedMx);
        fluxAssignedSinceStats.clear();
        fluxKeptThisPass.clear();
        fluxKeptWorkThisPass = 0;
        fluxPassWork.reset();
        fluxInputLog.clear();
        fluxLastStatsUs = 0;
        fluxStartupHost.clear();
        pheromonePassIdle.reset();
        pheromoneAssigned.clear();
    }
    {
        std::lock_guard<std::mutex> lock(fluxHistoryMx);
        fluxHistory.clear();
        fluxStatsClockUs = 0;
        fluxMergeAdvisedAtUs.clear();
    }
    {
        std::lock_guard<std::mutex> lock(fluxOffloadMx);
        fluxKnownRoomUs.clear();
        fluxCapacityUs.clear();
        fluxCapacityGen++;
        fluxPreference.clear();
        fluxCoverTargets = 0;
        fluxSpareTargetsAdvised = 0;
        fluxCoverLeftUs.clear();
        fluxAdmit.clear();
        fluxInputScale.store(1.0, std::memory_order_relaxed);
    }
    fluxRoutedSpare.store(0, std::memory_order_relaxed);
    fluxRoutedRest.store(0, std::memory_order_relaxed);
    fluxRoutedHeld.store(0, std::memory_order_relaxed);
    stateHashRing.clear();
    statePartitionBy.clear();
    funcStateRegMap.clear();
    capSatCache = CapacitySaturationCache{};
    runtimeSummary.reset();
}

} // namespace faabric::batch_scheduler