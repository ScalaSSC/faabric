// ModeFaaSPR: FaaSPR 
// Placement follows the paper's Algorithm 1 (vertical grouping along the
// critical path, horizontal splitting) and Algorithm 2 (placing priority),
// over all workers as one server group. 

#include <faabric/batch-scheduler/FaaSPRPlacement.h>
#include <faabric/batch-scheduler/StateAwareScheduler.h>
#include <faabric/redis/Redis.h>
#include <faabric/util/clock.h>
#include <faabric/util/locks.h>
#include <faabric/util/logging.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numeric>
#include <random>
#include <set>
#include <sstream>

namespace faabric::batch_scheduler {

// StateAwareScheduler.cpp
bool registerStateToRedis(const std::string& userFunctionParIdx,
                          const std::string& host);

namespace {

// Executor time of one request, us, for an operator never measured.
constexpr double kFaaSPRDefaultExecUs = 1000;

struct FaaSPROp
{
    std::string name;
    std::shared_ptr<Node> node;
    // Executor time of one request, us.
    double execUs = 0;
    // Instances (f.num in the paper).
    int num = 1;
};

}

void StateAwareScheduler::rescheduleAppFaaSPR(
  const HostMap& hostMap,
  const faabric::planner::ApplicationMetrics* metrics)
{
    if (!application || hostMap.empty()) {
        SPDLOG_WARN("FaaSPR: no application or no hosts to place it on");
        return;
    }
    auto& appNodes = application->getNodes();

    // Workers in a fixed order, each with its slots (R_j): the executors it
    // runs at once -- max_executors as the planner was given it, else as the
    // worker last reported it, else the workers' default. Never the slots a
    // worker registers with (OVERWRITE_SLOTS, 10^7 by default): sized by
    // those, every instance count, and with it every executor budget, was
    // in the millions, and no worker capped its executors.
    auto snapshot = getClusterSnapshot();
    std::vector<std::string> hosts;
    std::map<std::string, int> hostIndex;
    std::vector<int> slots;
    for (const auto& [ip, _] : hostMap) {
        hostIndex[ip] = static_cast<int>(hosts.size());
        hosts.push_back(ip);
        int s = maxExecutorsPerWorker;
        if (s <= 0) {
            auto statsIt = snapshot->stats.find(ip);
            s = statsIt != snapshot->stats.end() &&
                    statsIt->second.paridxcap() > 0
                  ? statsIt->second.paridxcap()
                  : kWorkerDefaultMaxExecutors;
        }
        slots.push_back(std::max(1, s));
    }
    const int n = static_cast<int>(hosts.size());
    const int totalSlots = std::accumulate(slots.begin(), slots.end(), 0);

    std::vector<FaaSPROp> ops;
    std::map<std::string, int> opIndex;
    for (const auto& [name, node] : appNodes) {
        opIndex[name] = static_cast<int>(ops.size());
        ops.push_back({ name, node });
    }
    const int m = static_cast<int>(ops.size());
    if (m == 0) {
        SPDLOG_WARN("FaaSPR: the application has no operators");
        return;
    }

    // ------------------------------------------------------------------
    // Instances per operator. Its request rate is what arrives, not what is
    // processed: the rate inputs reach the planner over the interval since
    // the last re-plan -- every input offered, those turned away included --
    // times the requests of it each input sets off (processed requests of it
    // per processed input), smoothed. Past its instances' capacity, what is
    // processed is only what they get through: sized by that, the instances
    // would grow by a few per cent a re-plan after a jump in the input rate.
    // The executor time per request is over everything recorded since the
    // metrics were last reset (processedTuples counts the same requests).
    // ------------------------------------------------------------------
    std::map<std::string, double> execUsTotal;
    if (metrics != nullptr) {
        execUsTotal = metrics->getOpExecutorTimeUs();
    }
    long inputsProcessed = 0;
    for (const auto& name : application->getInputNodes()) {
        auto nodeIt = appNodes.find(name);
        if (nodeIt != appNodes.end()) {
            inputsProcessed += std::max(0L, nodeIt->second->processedTuples);
        }
    }
    int64_t nowUs = faabric::util::getGlobalClock().epochMicros();
    double inputRate = 0;
    if (metrics != nullptr) {
        int64_t lastPlanUs = 0;
        {
            faabric::util::SharedLock lock(scheduleMx);
            lastPlanUs = faasprLastPlanUs;
        }
        // Whole seconds, the metrics' granularity: at least the last one.
        int windowSec =
          lastPlanUs > 0
            ? std::clamp(
                static_cast<int>(std::lround((nowUs - lastPlanUs) / 1e6)),
                1,
                kFaaSPRMaxRateWindowSec)
            : 1;
        inputRate = metrics->getScalingSignals(windowSec).avgInputRate;
    }
    std::map<std::string, double> rates;
    {
        faabric::util::FullLock lock(scheduleMx);
        for (auto& op : ops) {
            long count = std::max(0L, op.node->processedTuples);
            if (inputRate > 0 && inputsProcessed > 0) {
                double rate = inputRate * static_cast<double>(count) /
                              static_cast<double>(inputsProcessed);
                auto rateIt = faasprRate.find(op.name);
                faasprRate[op.name] = rateIt == faasprRate.end()
                                        ? rate
                                        : 0.5 * rateIt->second + 0.5 * rate;
            }
            auto execIt = execUsTotal.find(op.name);
            if (count > 0 && execIt != execUsTotal.end() &&
                execIt->second > 0) {
                op.execUs = execIt->second / static_cast<double>(count);
            }
        }
        if (metrics != nullptr) {
            faasprLastPlanUs = nowUs;
        }
        rates = faasprRate;
    }

    double measuredExecSum = 0;
    int measuredExecOps = 0;
    for (const auto& op : ops) {
        if (op.execUs > 0) {
            measuredExecSum += op.execUs;
            measuredExecOps++;
        }
    }
    const double fallbackExecUs = measuredExecOps > 0
                                    ? measuredExecSum / measuredExecOps
                                    : kFaaSPRDefaultExecUs;
    for (auto& op : ops) {
        if (op.execUs <= 0) {
            op.execUs = fallbackExecUs;
        }
    }

    bool measured = false;
    for (const auto& [name, rate] : rates) {
        if (rate > 0) {
            measured = true;
            break;
        }
    }
    long wanted = 0;
    for (auto& op : ops) {
        if (measured) {
            auto rateIt = rates.find(op.name);
            double rate = rateIt == rates.end() ? 0 : rateIt->second;
            // Concurrency (rate x duration), loaded to alpha.
            op.num = std::max(1,
                              static_cast<int>(std::ceil(rate * op.execUs /
                                                         1e6 / kFaaSPRAlpha)));
        } else {
            op.num = std::max(1, totalSlots / m);
        }
        wanted += op.num;
    }
    if (wanted > totalSlots) {
        double scale =
          static_cast<double>(totalSlots) / static_cast<double>(wanted);
        for (auto& op : ops) {
            op.num = std::max(1, static_cast<int>(std::floor(op.num * scale)));
        }
        SPDLOG_WARN("FaaSPR: {} instances wanted, {} slots: scaled down",
                    wanted,
                    totalSlots);
    }

    // ------------------------------------------------------------------
    // Edges, weighted by the expected cross-worker cost of one request of
    // their source: chained calls per request x faasprNetUs.
    // ------------------------------------------------------------------
    std::map<std::pair<std::string, std::string>, int> edgeCounts;
    for (const auto& conn : application->getConnectionsWithWeight()) {
        edgeCounts[{ conn.input, conn.output }] = conn.weight;
    }
    const double netUs = faasprNetUs.load(std::memory_order_relaxed);
    const double coldStartUs =
      faasprColdStartUs.load(std::memory_order_relaxed);
    std::vector<faaspr::Edge> edges;
    for (const auto& [src, dests] : application->getConnections()) {
        auto srcIt = opIndex.find(src);
        if (srcIt == opIndex.end()) {
            continue;
        }
        std::set<std::string> seen;
        for (const auto& dest : dests) {
            auto destIt = opIndex.find(dest);
            if (destIt == opIndex.end() || !seen.insert(dest).second ||
                destIt->second == srcIt->second) {
                continue;
            }
            double calls = 1.0;
            long srcCount = ops[srcIt->second].node->processedTuples;
            auto countIt = edgeCounts.find({ src, dest });
            if (countIt != edgeCounts.end() && srcCount > 0) {
                calls = static_cast<double>(countIt->second) /
                        static_cast<double>(srcCount);
            }
            edges.push_back({ srcIt->second, destIt->second, calls * netUs });
        }
    }

    // Last re-plan's instances, the base of Algorithm 2's reuse term.
    std::vector<std::vector<int>> lastP(m, std::vector<int>(n, 0));
    {
        faabric::util::SharedLock lock(scheduleMx);
        for (int i = 0; i < m; i++) {
            auto opIt = faasprLastPlacement.find(ops[i].name);
            if (opIt == faasprLastPlacement.end()) {
                continue;
            }
            for (const auto& [ip, count] : opIt->second) {
                auto hIt = hostIndex.find(ip);
                if (hIt != hostIndex.end()) {
                    lastP[i][hIt->second] = count;
                }
            }
        }
    }

    std::vector<faaspr::Operator> placeOps;
    for (const auto& op : ops) {
        placeOps.push_back({ op.execUs, op.num });
    }
    auto planned =
      faaspr::place(placeOps, edges, slots, lastP, coldStartUs, kFaaSPRHGLimit);
    if (planned.relaxed) {
        SPDLOG_WARN("FaaSPR: the operators do not fit one horizontal group "
                    "per worker; placed instance by instance");
    }
    const auto& P = planned.placement;
    const auto& groups = planned.groups;

    // ------------------------------------------------------------------
    // The placement as routing tables and units of state.
    // ------------------------------------------------------------------
    std::map<std::string, std::string> oldStateHost;
    {
        faabric::util::SharedLock lock(scheduleMx);
        oldStateHost = stateHost;
    }
    std::map<std::string, std::string> newStateHost;
    std::map<std::string, int> newFunctionParallelism;
    std::map<std::string, std::map<std::string, double>> newStatelessReqWeight;
    std::map<std::string, std::map<int, double>> newParStateReqWeight;
    std::vector<int> placed(m, 0);
    for (int i = 0; i < m; i++) {
        placed[i] = std::accumulate(P[i].begin(), P[i].end(), 0);
    }

    for (int i = 0; i < m; i++) {
        const auto& op = ops[i];
        if (placed[i] == 0) {
            continue;
        }
        double total = static_cast<double>(placed[i]);
        if (op.node->type == STATELESS) {
            for (int j = 0; j < n; j++) {
                if (P[i][j] > 0) {
                    newStatelessReqWeight[op.name + "_0"][hosts[j]] =
                      P[i][j] / total;
                }
            }
        } else if (op.node->type == PARTITIONED_STATEFUL) {
            // One paridx per worker with instances, its keys in proportion to
            // them. A worker keeps the paridx it held while that number is
            // still in use: the ring plants a paridx's points by its number,
            // so renumbering would move nearly every key -- its state, and
            // the requests queued for it -- at every re-plan.
            std::vector<int> holders;
            for (int j = 0; j < n; j++) {
                if (P[i][j] > 0) {
                    holders.push_back(j);
                }
            }
            const int p = static_cast<int>(holders.size());
            std::vector<int> idxOf(n, -1);
            std::vector<bool> taken(p, false);
            for (int k = 0; k < p; k++) {
                auto oldIt =
                  oldStateHost.find(op.name + "_" + std::to_string(k));
                if (oldIt == oldStateHost.end()) {
                    continue;
                }
                auto hIt = hostIndex.find(oldIt->second);
                if (hIt != hostIndex.end() && P[i][hIt->second] > 0 &&
                    idxOf[hIt->second] < 0) {
                    idxOf[hIt->second] = k;
                    taken[k] = true;
                }
            }
            int next = 0;
            for (int j : holders) {
                if (idxOf[j] >= 0) {
                    continue;
                }
                while (taken[next]) {
                    next++;
                }
                idxOf[j] = next;
                taken[next] = true;
            }
            for (int j : holders) {
                newParStateReqWeight[op.name][idxOf[j]] = P[i][j] / total;
                newStateHost[op.name + "_" + std::to_string(idxOf[j])] =
                  hosts[j];
            }
            newFunctionParallelism[op.name] = p;
        } else {
            // Shuffled: its declared paridx over its workers in proportion
            // to their instances (largest remainder), each kept where it
            // was while that worker has room for it.
            int p = std::max(1, op.node->parallelism);
            std::vector<int> quota(n, 0);
            std::vector<std::pair<double, int>> remainders;
            int assigned = 0;
            for (int j = 0; j < n; j++) {
                double exact = p * P[i][j] / total;
                quota[j] = static_cast<int>(std::floor(exact));
                assigned += quota[j];
                if (P[i][j] > 0) {
                    remainders.emplace_back(exact - quota[j], j);
                }
            }
            std::stable_sort(
              remainders.begin(),
              remainders.end(),
              [](const auto& a, const auto& b) { return a.first > b.first; });
            for (size_t r = 0; assigned < p && !remainders.empty();
                 r = (r + 1) % remainders.size()) {
                quota[remainders[r].second]++;
                assigned++;
            }
            std::vector<int> paridxHost(p, -1);
            for (int k = 0; k < p; k++) {
                auto oldIt =
                  oldStateHost.find(op.name + "_" + std::to_string(k));
                if (oldIt == oldStateHost.end()) {
                    continue;
                }
                auto hIt = hostIndex.find(oldIt->second);
                if (hIt != hostIndex.end() && quota[hIt->second] > 0) {
                    paridxHost[k] = hIt->second;
                    quota[hIt->second]--;
                }
            }
            for (int k = 0; k < p; k++) {
                if (paridxHost[k] >= 0) {
                    continue;
                }
                for (int j = 0; j < n; j++) {
                    if (quota[j] > 0) {
                        paridxHost[k] = j;
                        quota[j]--;
                        break;
                    }
                }
                if (paridxHost[k] < 0) {
                    paridxHost[k] = static_cast<int>(
                      std::max_element(P[i].begin(), P[i].end()) -
                      P[i].begin());
                }
            }
            for (int k = 0; k < p; k++) {
                newStateHost[op.name + "_" + std::to_string(k)] =
                  hosts[paridxHost[k]];
            }
            newFunctionParallelism[op.name] = p;
        }
    }

    stateHost = newStateHost;
    functionParallelism = newFunctionParallelism;

    std::vector<std::shared_ptr<Node>> allNodes;
    for (const auto& op : ops) {
        allNodes.push_back(op.node);
    }
    auto operators = buildScheduledOperatorsForGroup(
      0, allNodes, {}, newStatelessReqWeight, newParStateReqWeight);
    for (auto& [name, sop] : operators) {
        int i = opIndex.at(name);
        if (sop.node.type == STATEFUL) {
            // Each worker in proportion to the paridx it holds.
            sop.weightDist.clear();
            for (const auto& [idx, ip] : sop.parallelismDist) {
                sop.weightDist[ip] += 1.0 / sop.parallelismDist.size();
            }
        }
        sop.executorDist.clear();
        sop.capacityRate.clear();
        for (const auto& [ip, weight] : sop.weightDist) {
            int instances = P[i][hostIndex.at(ip)];
            sop.executorDist[ip] = std::max(1, instances);
            sop.capacityRate[ip] =
              kFaaSPRAlpha * std::max(1, instances) * 1e6 / ops[i].execUs;
        }
    }
    scheduledOperatorsMap = std::move(operators);

    runtimeSummary.initScheduledOperators(
      *application, scheduledOperatorsMap, true, scheduleMode);

    stateHashRing.clear();
    redis::Redis& redis = redis::Redis::getState();
    redis.flushAll();
    for (const auto& [stateName, ip] : stateHost) {
        registerStateToRedis(stateName, ip);
    }
    for (const auto& [userFunction, partitionBy] : statePartitionBy) {
        auto weightIt = newParStateReqWeight.find(userFunction);
        if (weightIt == newParStateReqWeight.end()) {
            SPDLOG_ERROR("FaaSPR: partitioned {} has no instances",
                         userFunction);
            throw std::runtime_error("Partitioned operator not placed");
        }
        stateHashRing[userFunction] =
          std::make_shared<faabric::util::ConsistentHashRing>(weightIt->second);
    }

    {
        faabric::util::FullLock lock(scheduleMx);
        faasprLastPlacement.clear();
        for (int i = 0; i < m; i++) {
            for (int j = 0; j < n; j++) {
                if (P[i][j] > 0) {
                    faasprLastPlacement[ops[i].name][hosts[j]] = P[i][j];
                }
            }
        }
    }

    std::vector<int> groupOf(m, -1);
    for (int g = 0; g < static_cast<int>(groups.size()); g++) {
        for (int f : groups[g]) {
            groupOf[f] = g;
        }
    }
    for (int i = 0; i < m; i++) {
        std::ostringstream oss;
        bool first = true;
        for (int j = 0; j < n; j++) {
            if (P[i][j] == 0) {
                continue;
            }
            oss << (first ? "" : ", ") << hosts[j] << ":" << P[i][j];
            first = false;
        }
        SPDLOG_INFO("FaaSPR: {} group {}, {} instances ({:.0f} req/s x "
                    "{:.0f} us{}) on {}",
                    ops[i].name,
                    groupOf[i],
                    placed[i],
                    rates.contains(ops[i].name) ? rates.at(ops[i].name) : 0.0,
                    ops[i].execUs,
                    measured ? "" : ", unmeasured: equal shares",
                    oss.str());
    }
    printScheduleInfomation();
}

bool StateAwareScheduler::keepsLocalStatelessFaaSPR(const faabric::Message& msg)
{
    if (scheduleMode != ModeFaaSPR) {
        return false;
    }
    std::string userFunc = msg.user() + "_" + msg.function();
    faabric::util::SharedLock lock(scheduleMx);
    auto it = scheduledOperatorsMap.find(userFunc);
    return it != scheduledOperatorsMap.end() &&
           it->second.node.type == STATELESS &&
           it->second.weightDist.contains(localHost);
}

bool StateAwareScheduler::faasprTakeLocal(const std::string& userFunc)
{
    double rate = 0;
    {
        faabric::util::SharedLock lock(scheduleMx);
        auto it = scheduledOperatorsMap.find(userFunc);
        if (it == scheduledOperatorsMap.end()) {
            return false;
        }
        auto rateIt = it->second.capacityRate.find(localHost);
        if (rateIt == it->second.capacityRate.end()) {
            return false;
        }
        rate = rateIt->second;
    }
    if (rate <= 0) {
        return false;
    }
    int64_t nowUs = faabric::util::getGlobalClock().epochMicros();
    std::lock_guard<std::mutex> lock(faasprBudgetMx);
    auto& budget = faasprBudget[userFunc];
    if (nowUs - budget.windowStartUs >= 1000000) {
        budget.windowStartUs = nowUs;
        budget.used = 0;
    }
    if (budget.used + 1 > rate) {
        return false;
    }
    budget.used += 1;
    return true;
}

std::string StateAwareScheduler::scheduleStatelessMessageFaaSPR(
  const std::string& userFunc,
  const HostMap& hostMap,
  const std::unique_ptr<Message>& msg)
{
    msg->set_messagetype(0);
    if (!isplanner && faasprTakeLocal(userFunc)) {
        return localHost;
    }

    // By instance share; a worker over its own capacity sends to another.
    std::vector<std::pair<std::string, double>> candidates;
    double total = 0;
    {
        faabric::util::SharedLock lock(scheduleMx);
        auto it = scheduledOperatorsMap.find(userFunc);
        if (it != scheduledOperatorsMap.end()) {
            for (const auto& [ip, weight] : it->second.weightDist) {
                if ((!isplanner && ip == localHost) || weight <= 0 ||
                    !hostMap.contains(ip)) {
                    continue;
                }
                candidates.emplace_back(ip, weight);
                total += weight;
            }
        }
    }
    if (candidates.empty()) {
        if (!isplanner) {
            return localHost;
        }
        std::string func = userFunc;
        return scheduleStatelessMessageRoundRobin(func, hostMap, msg);
    }
    thread_local std::mt19937_64 rng(std::random_device{}());
    std::uniform_real_distribution<double> dist(0.0, total);
    double pick = dist(rng);
    for (const auto& [ip, weight] : candidates) {
        if (pick < weight) {
            return ip;
        }
        pick -= weight;
    }
    return candidates.back().first;
}

int StateAwareScheduler::faasprLocalParidx(const std::string& userFunc)
{
    std::vector<int> local;
    {
        faabric::util::SharedLock lock(scheduleMx);
        if (statePartitionBy.contains(userFunc)) {
            return -1;
        }
        auto parIt = functionParallelism.find(userFunc);
        if (parIt == functionParallelism.end()) {
            return -1;
        }
        for (int i = 0; i < parIt->second; i++) {
            auto it = stateHost.find(userFunc + "_" + std::to_string(i));
            if (it != stateHost.end() && it->second == localHost) {
                local.push_back(i);
            }
        }
    }
    if (local.empty() || !faasprTakeLocal(userFunc)) {
        return -1;
    }
    return local[faasprLocalRr.fetch_add(1, std::memory_order_relaxed) %
                 local.size()];
}

}
