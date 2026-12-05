#pragma once

#include <string>
#include <vector>

// FaaSPR's placement (Jia et al., IEEE/ACM ToN 33(4), 2025): Algorithm 1
// (vertical grouping along the critical path, horizontal splitting) and
// Algorithm 2 (placing priority), over one group of servers. Pure: see
// StateAwareScheduler::rescheduleAppFaaSPR for where its inputs come from.
namespace faabric::batch_scheduler::faaspr {

struct Operator
{
    // Executor time of one request, us (node weight on the critical path).
    double execUs;
    // Instances to place (f.num).
    int num;
};

struct Edge
{
    int from;
    int to;
    // Expected cross-worker cost of one request of `from`, us.
    double weightUs;
};

struct Result
{
    // Vertical groups, as operator indices.
    std::vector<std::vector<int>> groups;
    // [operator][server] -> instances.
    std::vector<std::vector<int>> placement;
    // Not even one group per operator fitted: one group per operator, a
    // horizontal group that fitted no server spread over those with room
    // (past a server's slots only where none had any left).
    bool relaxed = false;
};

// `slots[j]`: instances server j takes. `lastPlacement` as `placement`, of the
// previous plan (or empty). `reuseUs`: worth of keeping an instance where it
// was (the paper's cold start time). `hgLimit`: least instances of each
// operator in a horizontal group (the paper uses 4).
Result place(const std::vector<Operator>& ops,
             const std::vector<Edge>& edges,
             const std::vector<int>& slots,
             const std::vector<std::vector<int>>& lastPlacement,
             double reuseUs,
             int hgLimit);

}
