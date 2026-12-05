#include <faabric/batch-scheduler/FaaSPRPlacement.h>

#include <algorithm>
#include <numeric>
#include <utility>

namespace faabric::batch_scheduler::faaspr {

namespace {

constexpr double kAggregate = 1e-6;

using Placement = std::vector<std::vector<int>>;

}

Result place(const std::vector<Operator>& ops,
             const std::vector<Edge>& edges,
             const std::vector<int>& slots,
             const std::vector<std::vector<int>>& lastPlacement,
             double reuseUs,
             int hgLimit)
{
    const int m = static_cast<int>(ops.size());
    const int n = static_cast<int>(slots.size());
    Result result;
    if (m == 0 || n == 0) {
        return result;
    }
    hgLimit = std::max(1, hgLimit);

    std::vector<std::vector<int>> inEdges(m);
    std::vector<std::vector<int>> outEdges(m);
    for (int e = 0; e < static_cast<int>(edges.size()); e++) {
        outEdges[edges[e].from].push_back(e);
        inEdges[edges[e].to].push_back(e);
    }
    auto lastAt = [&](int f, int j) {
        if (f < static_cast<int>(lastPlacement.size()) &&
            j < static_cast<int>(lastPlacement[f].size())) {
            return lastPlacement[f][j];
        }
        return 0;
    };

    // Topological order for the critical path; operators on a cycle, if any,
    // go last, their back edges ignored.
    std::vector<int> topo;
    {
        std::vector<int> indegree(m, 0);
        for (const auto& edge : edges) {
            indegree[edge.to]++;
        }
        std::vector<int> ready;
        for (int i = m - 1; i >= 0; i--) {
            if (indegree[i] == 0) {
                ready.push_back(i);
            }
        }
        std::vector<bool> done(m, false);
        while (!ready.empty()) {
            int u = ready.back();
            ready.pop_back();
            done[u] = true;
            topo.push_back(u);
            for (int e : outEdges[u]) {
                if (--indegree[edges[e].to] == 0) {
                    ready.push_back(edges[e].to);
                }
            }
        }
        for (int i = 0; i < m; i++) {
            if (!done[i]) {
                topo.push_back(i);
            }
        }
    }
    std::vector<int> topoPos(m);
    for (int i = 0; i < m; i++) {
        topoPos[topo[i]] = i;
    }

    auto groupIndexOf = [&](const std::vector<std::vector<int>>& groups) {
        std::vector<int> groupOf(m, -1);
        for (int g = 0; g < static_cast<int>(groups.size()); g++) {
            for (int f : groups[g]) {
                groupOf[f] = g;
            }
        }
        return groupOf;
    };

    // Algorithm 1, lines 5-7: the edges between groups on the critical path,
    // heaviest first. A path weighs its operators' executor time and the
    // cost of its edges between groups.
    auto criticalEdges = [&](const std::vector<int>& groupOf) {
        std::vector<double> dist(m, 0);
        std::vector<int> predEdge(m, -1);
        for (int u : topo) {
            double best = 0;
            for (int e : inEdges[u]) {
                int from = edges[e].from;
                if (topoPos[from] >= topoPos[u]) {
                    continue;
                }
                double cand =
                  dist[from] +
                  (groupOf[from] != groupOf[u] ? edges[e].weightUs : 0.0);
                if (cand > best) {
                    best = cand;
                    predEdge[u] = e;
                }
            }
            dist[u] = ops[u].execUs + best;
        }
        int end = static_cast<int>(std::max_element(dist.begin(), dist.end()) -
                                   dist.begin());
        std::vector<int> path;
        for (int u = end; predEdge[u] >= 0; u = edges[predEdge[u]].from) {
            int e = predEdge[u];
            if (groupOf[edges[e].from] != groupOf[edges[e].to] &&
                edges[e].weightUs > 0) {
                path.push_back(e);
            }
        }
        std::stable_sort(path.begin(), path.end(), [&](int a, int b) {
            return edges[a].weightUs > edges[b].weightUs;
        });
        return path;
    };

    // Algorithm 2: what placing horizontal group `hg` (operator, instances)
    // of vertical group `g`, `h` horizontal groups in all, on server j is
    // worth.
    auto priority = [&](const std::vector<std::pair<int, int>>& hg,
                        int g,
                        int h,
                        int j,
                        const std::vector<int>& groupOf,
                        const Placement& P) {
        double p = 0;
        for (const auto& [f, part] : hg) {
            // Lines 6-12: reuse what this server had last time.
            int reuseCap = lastAt(f, j);
            int occupied = P[f][j];
            if (reuseCap > occupied) {
                int reuseNum = std::min(reuseCap - occupied, part);
                p += static_cast<double>(h * reuseNum) /
                     static_cast<double>(ops[f].num) * reuseUs;
            }
            // Lines 13-20: local transfer with neighbours of other groups
            // already here.
            for (int e : inEdges[f]) {
                int other = edges[e].from;
                if (groupOf[other] != g) {
                    p += static_cast<double>(P[other][j]) /
                         static_cast<double>(ops[other].num) *
                         edges[e].weightUs;
                }
            }
            for (int e : outEdges[f]) {
                int other = edges[e].to;
                if (groupOf[other] != g) {
                    p += static_cast<double>(P[other][j]) /
                         static_cast<double>(ops[other].num) *
                         edges[e].weightUs;
                }
            }
            // Line 21.
            p += P[f][j] * kAggregate;
        }
        return p;
    };

    // GetPlaceStrategy (Algorithm 1, lines 19-33). False if some horizontal
    // group fits no server -- unless `split`, which then spreads that group
    // over the servers with room, best priority first, and past a server's
    // slots only where none has any left.
    auto placeGroups = [&](const std::vector<std::vector<int>>& groups,
                           Placement& P,
                           bool split) {
        P.assign(m, std::vector<int>(n, 0));
        std::vector<int> used(n, 0);
        std::vector<int> groupOf = groupIndexOf(groups);

        std::vector<int> order(groups.size());
        std::iota(order.begin(), order.end(), 0);
        auto groupSize = [&](int g) {
            int total = 0;
            for (int f : groups[g]) {
                total += ops[f].num;
            }
            return total;
        };
        std::stable_sort(order.begin(), order.end(), [&](int a, int b) {
            return groupSize(a) > groupSize(b);
        });

        for (int g : order) {
            const auto& vg = groups[g];
            // Lines 22-23: at least hgLimit instances of each operator per
            // horizontal group, no more groups than servers.
            int h = n;
            for (int f : vg) {
                h = std::min(h, std::max(1, ops[f].num / hgLimit));
            }
            for (int k = 0; k < h; k++) {
                // Line 26: an even split of every operator's instances.
                std::vector<std::pair<int, int>> hg;
                int need = 0;
                for (int f : vg) {
                    int part = ops[f].num / h + (k < ops[f].num % h ? 1 : 0);
                    if (part > 0) {
                        hg.emplace_back(f, part);
                        need += part;
                    }
                }
                if (need == 0) {
                    continue;
                }
                // Lines 27-32: the server with the highest priority, the
                // lowest index among equals.
                int best = -1;
                double bestPriority = -1;
                for (int j = 0; j < n; j++) {
                    if (used[j] + need > slots[j]) {
                        continue;
                    }
                    double p = priority(hg, g, h, j, groupOf, P);
                    if (p > bestPriority) {
                        bestPriority = p;
                        best = j;
                    }
                }
                if (best >= 0) {
                    for (const auto& [f, part] : hg) {
                        P[f][best] += part;
                    }
                    used[best] += need;
                    continue;
                }
                if (!split) {
                    return false;
                }
                // Instance by instance, round the group's operators, each to
                // the best server with a slot left.
                std::vector<std::pair<int, int>> left = hg;
                bool any = true;
                while (any) {
                    any = false;
                    for (auto& [f, remaining] : left) {
                        if (remaining == 0) {
                            continue;
                        }
                        any = true;
                        std::vector<std::pair<int, int>> one{ { f, 1 } };
                        int target = -1;
                        double targetPriority = -1;
                        for (int j = 0; j < n; j++) {
                            if (used[j] >= slots[j]) {
                                continue;
                            }
                            double p = priority(one, g, h, j, groupOf, P);
                            if (p > targetPriority) {
                                targetPriority = p;
                                target = j;
                            }
                        }
                        if (target < 0) {
                            target = static_cast<int>(
                              std::min_element(used.begin(), used.end()) -
                              used.begin());
                        }
                        P[f][target]++;
                        used[target]++;
                        remaining--;
                    }
                }
            }
        }
        return true;
    };

    // Algorithm 1: from one group per operator, merge the two groups across
    // the heaviest edge of the critical path that still leaves a feasible
    // placement, until none does.
    std::vector<std::vector<int>> groups;
    for (int i = 0; i < m; i++) {
        groups.push_back({ i });
    }
    Placement P;
    if (placeGroups(groups, P, false)) {
        while (true) {
            std::vector<int> groupOf = groupIndexOf(groups);
            bool merged = false;
            for (int e : criticalEdges(groupOf)) {
                int ga = groupOf[edges[e].from];
                int gb = groupOf[edges[e].to];
                if (ga == gb) {
                    continue;
                }
                auto trial = groups;
                trial[ga].insert(
                  trial[ga].end(), trial[gb].begin(), trial[gb].end());
                trial.erase(trial.begin() + gb);
                Placement trialP;
                if (placeGroups(trial, trialP, false)) {
                    groups = std::move(trial);
                    P = std::move(trialP);
                    merged = true;
                    break;
                }
            }
            if (!merged) {
                break;
            }
        }
        result.groups = std::move(groups);
        result.placement = std::move(P);
        return result;
    }

    // Not even one group per operator fits: one group per operator still,
    // a horizontal group that fits no server spread over those with room.
    result.relaxed = true;
    placeGroups(groups, P, true);
    result.groups = std::move(groups);
    result.placement = std::move(P);
    return result;
}

}
