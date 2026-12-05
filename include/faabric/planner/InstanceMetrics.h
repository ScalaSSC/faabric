#pragma once

#include <faabric/proto/faabric.pb.h>
#include <faabric/util/locks.h>
#include <faabric/util/logging.h>

#include <algorithm>
#include <map>
#include <memory>
#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>
#include <shared_mutex>
#include <string>

namespace faabric::planner {

// TODO - Period is not used yet
class InstanceMetrics
{
  public:
    InstanceMetrics(std::string instanceNameIn, int periodIn)
      : instanceName(instanceNameIn)
      , period(periodIn) {};

    long getCount() const
    {
        faabric::util::FullLock lock(instMx);
        return count;
    }

    // Executor time the requests took, in us: each batch's span once, split
    // over the requests it ran -- every request of a batch is stamped with
    // the whole batch's span.
    double getExecutorTimeUs() const
    {
        faabric::util::SharedLock lock(instMx);
        return executorTimeUs;
    }

    // Plain-value copy of the running lifecycle averages, for numeric
    // consumers (e.g. the mode-4 non-linear scaling model). Counts and
    // averages are cumulative since start/reset; interval values are obtained
    // by count-weighted deltas between two snapshots.
    struct Snapshot
    {
        long count = 0;
        double plannerQueueTime = 0.0;
        double plannerConsumeTime = 0.0;
        double dispatchTime = 0.0;
        double workerQueueTime = 0.0;
        double workerExecTime = 0.0;
    };

    Snapshot snapshot() const
    {
        faabric::util::SharedLock lock(instMx);
        return { count,           avgPlannerQueueTime, avgPlannerConsumeTime,
                 avgDispatchTime, avgWorkerQueueTime,  avgWorkerExecuteTime };
    }

    void record(const std::shared_ptr<faabric::Message>& msg)
    {
        faabric::util::FullLock lock(instMx);

        int newPlannerQueueTime =
          msg->plannerpoptime() - msg->plannerqueuetime();
        int newPlannerConsumeTime =
          msg->plannerdispatchtime() - msg->plannerpoptime();
        int newDistpatchTime =
          msg->dispatchreceivetime() - msg->plannerdispatchtime();
        int newWorkerQueueTime = msg->workerqueuewaittime();
        int newExecutorPrepTime = msg->executorpreparetime();
        int newWorkerExecuteTime =
          msg->workerexecuteend() - msg->workerexecutestart();
        // The CPU time spent in the function over that span (us).
        double newWorkerExecuteCpuTime = static_cast<double>(
          std::max<int64_t>(0, msg->workerexecutecputime()));
        int newExecuteBatchSize = msg->executebatchsize();
        bool isSchedLocally = msg->isscheduledlocally();

        count++;

        avgPlannerQueueTime =
          avgPlannerQueueTime +
          (static_cast<double>(newPlannerQueueTime) - avgPlannerQueueTime) /
            static_cast<double>(count);
        avgPlannerConsumeTime =
          avgPlannerConsumeTime +
          (static_cast<double>(newPlannerConsumeTime) - avgPlannerConsumeTime) /
            static_cast<double>(count);
        // Dispatch time is calculated cross workers, if the platform does not
        // support ntp. It can be negative.
        if (newDistpatchTime >= 0) {
            avgDispatchTime =
              avgDispatchTime +
              (static_cast<double>(newDistpatchTime) - avgDispatchTime) /
                static_cast<double>(count);
        }
        avgWorkerQueueTime =
          avgWorkerQueueTime +
          (static_cast<double>(newWorkerQueueTime) - avgWorkerQueueTime) /
            static_cast<double>(count);
        avgExecutorPrepTime =
          avgExecutorPrepTime +
          (static_cast<double>(newExecutorPrepTime) - avgExecutorPrepTime) /
            static_cast<double>(count);
        avgWorkerExecuteTime =
          avgWorkerExecuteTime +
          (static_cast<double>(newWorkerExecuteTime) - avgWorkerExecuteTime) /
            static_cast<double>(count);
        avgWorkerExecuteCpuTime =
          avgWorkerExecuteCpuTime +
          (newWorkerExecuteCpuTime - avgWorkerExecuteCpuTime) /
            static_cast<double>(count);
        executorTimeUs +=
          static_cast<double>(std::max(0, newWorkerExecuteTime)) /
          std::max(1, newExecuteBatchSize);
        int recordBatchSize = ++batchCounter[newExecuteBatchSize];
        if (recordBatchSize >= newExecuteBatchSize) {
            batchCount++;
            avgExecuteBatchSize =
              avgExecuteBatchSize +
              (static_cast<double>(newExecuteBatchSize) - avgExecuteBatchSize) /
                static_cast<double>(batchCount);
            batchCounter[newExecuteBatchSize] = 0;
        }

        if (isSchedLocally) {
            numSchedLocally++;
        }
        std::string host = msg->executedhost();
        hostStats[host]++;

        // How many times the request went on to another worker (ModeFlux).
        int forwards = std::max(0, msg->forwardcount());
        totalForwards += forwards;
        maxForwardCount = std::max(maxForwardCount, forwards);
        forwardCountHist[std::min(forwards, 3)]++;
    }

    // A request recorded above whose input reached the planner once the run
    // had warmed up (ApplicationMetrics' stableWarmupSec), with how many
    // times it went on to another worker.
    void recordStable(int forwards)
    {
        faabric::util::FullLock lock(instMx);
        countStable++;
        forwardCountHistStable[std::min(std::max(0, forwards), 3)]++;
    }

    std::string getMetrics() const
    {
        SPDLOG_INFO("Getting metrics for instance {}", instanceName);
        faabric::util::FullLock lock(instMx);

        rapidjson::Document doc;
        doc.SetObject();
        auto& alloc = doc.GetAllocator();

        doc.AddMember(
          "instanceName", rapidjson::Value(instanceName.c_str(), alloc), alloc);
        doc.AddMember("period", period, alloc);
        doc.AddMember("count", count, alloc);
        double schedLocallyRate =
          static_cast<double>(numSchedLocally) / static_cast<double>(count);
        doc.AddMember("schedLocallyRate", schedLocallyRate, alloc);
        doc.AddMember("avgPlannerScheduleTime", avgPlannerQueueTime, alloc);
        doc.AddMember("avgPlannerDispatchTime", avgPlannerConsumeTime, alloc);
        doc.AddMember("avgDispatchTime", avgDispatchTime, alloc);
        doc.AddMember("avgWorkerQueueTime", avgWorkerQueueTime, alloc);
        doc.AddMember("avgExecutorPrepTime", avgExecutorPrepTime, alloc);
        doc.AddMember("avgWorkerExecuteTime", avgWorkerExecuteTime, alloc);
        doc.AddMember(
          "avgWorkerExecuteCpuTime", avgWorkerExecuteCpuTime, alloc);
        doc.AddMember("avgExecuteBatchSize", avgExecuteBatchSize, alloc);

        rapidjson::Value hostStatsObj(rapidjson::kObjectType);
        for (const auto& [host, stat] : hostStats) {
            rapidjson::Value key;
            key.SetString(host.c_str(),
                          static_cast<rapidjson::SizeType>(host.size()),
                          alloc);
            rapidjson::Value value;
            value.SetInt(stat);
            hostStatsObj.AddMember(key, value, alloc);
        }
        doc.AddMember("hostStats", hostStatsObj, alloc);

        // Times each request went on to another worker after first reaching
        // one: the average, the most, and how many requests went 0, 1, 2, and
        // 3 or more times.
        double avgForwardCount =
          count > 0 ? static_cast<double>(totalForwards) / count : 0.0;
        doc.AddMember("avgForwardCount", avgForwardCount, alloc);
        doc.AddMember("maxForwardCount", maxForwardCount, alloc);
        auto forwardHist = [&alloc](const std::map<int, long>& hist) {
            rapidjson::Value obj(rapidjson::kObjectType);
            for (int forwards = 0; forwards <= 3; forwards++) {
                std::string key =
                  forwards < 3 ? std::to_string(forwards) : std::string("3+");
                auto it = hist.find(forwards);
                long n = it == hist.end() ? 0 : it->second;
                obj.AddMember(
                  rapidjson::Value(key.c_str(), alloc).Move(), n, alloc);
            }
            return obj;
        };
        doc.AddMember("forwardCountHist", forwardHist(forwardCountHist), alloc);
        // The same for the requests of inputs that arrived once warmed up.
        doc.AddMember("countStable", countStable, alloc);
        doc.AddMember("executorTimeUs", executorTimeUs, alloc);
        doc.AddMember(
          "forwardCountHistStable", forwardHist(forwardCountHistStable), alloc);

        rapidjson::StringBuffer buffer;
        rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
        doc.Accept(writer);

        SPDLOG_INFO("Returning metrics: {}", buffer.GetString());
        return buffer.GetString();
    }

    void reset()
    {
        faabric::util::FullLock lock(instMx);

        count = 0;
        batchCount = 0;
        numSchedLocally = 0;

        avgPlannerQueueTime = 0.0;
        avgPlannerConsumeTime = 0.0;
        avgDispatchTime = 0.0;
        avgWorkerQueueTime = 0.0;
        avgExecutorPrepTime = 0.0;
        avgWorkerExecuteTime = 0.0;
        avgWorkerExecuteCpuTime = 0.0;
        avgExecuteBatchSize = 0.0;
        executorTimeUs = 0.0;

        batchCounter.clear();
        hostStats.clear();

        totalForwards = 0;
        maxForwardCount = 0;
        forwardCountHist.clear();
        countStable = 0;
        forwardCountHistStable.clear();
    }

  private:
    // Name is User_Func_Par
    mutable std::shared_mutex instMx;
    const std::string instanceName;
    const int period;
    long count = 0;
    long batchCount = 0;
    long numSchedLocally = 0;

    double avgPlannerQueueTime = 0.0;
    double avgPlannerConsumeTime = 0.0;
    double avgDispatchTime = 0.0;
    double avgWorkerQueueTime = 0.0;
    double avgExecutorPrepTime = 0.0;
    double avgWorkerExecuteTime = 0.0;
    double avgWorkerExecuteCpuTime = 0.0;
    double avgExecuteBatchSize = 0.0;
    // See getExecutorTimeUs.
    double executorTimeUs = 0.0;
    std::map<int, int> batchCounter;
    std::map<std::string, int> hostStats;

    long totalForwards = 0;
    int maxForwardCount = 0;
    // Forward count (capped at 3, meaning "3 or more") : requests.
    std::map<int, long> forwardCountHist;
    // See recordStable.
    long countStable = 0;
    std::map<int, long> forwardCountHistStable;
};

}
