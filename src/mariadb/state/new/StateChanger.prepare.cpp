//
// Created by cheesekun on 6/27/23.
//

#include <algorithm>
#include <atomic>
#include <cmath>
#include <future>
#include <set>
#include <sstream>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>

#include <execution>

#include <fmt/color.h>

#include "GIDIndexWriter.hpp"
#include "StateLogWriter.hpp"
#include "analysis/TaintAnalyzer.hpp"
#include "cluster/StateCluster.hpp"

#include "base/TaskExecutor.hpp"
#include "utils/StringUtil.hpp"
#include "StateChanger.hpp"

#include "StateChangeReport.hpp"
#include "StateChangeReplayPlan.hpp"
#include "PrepareCommonSummary.hpp"


namespace {
    bool isTransactionInScope(const ultraverse::state::v2::StateChangePlan &plan,
                              const std::unordered_set<ultraverse::state::v2::gid_t> &skipGids,
                              ultraverse::state::v2::gid_t gid,
                              const ultraverse::state::v2::Transaction &transaction) {
        if (!transaction.isRelatedToDatabase(plan.dbName())) {
            return false;
        }
        if (plan.hasGidRange()) {
            if (gid < plan.startGid() || gid > plan.endGid()) {
                return false;
            }
        }
        if (!skipGids.empty() && skipGids.find(gid) != skipGids.end()) {
            return false;
        }
        return true;
    }

    std::vector<size_t> buildAutoRollbackIndices(size_t totalCount, double ratio) {
        std::vector<size_t> indices;
        if (totalCount == 0) {
            return indices;
        }

        if (ratio < 0.0) {
            ratio = 0.0;
        } else if (ratio > 1.0) {
            ratio = 1.0;
        }

        if (ratio == 0.0) {
            return indices;
        }

        auto targetCount = static_cast<size_t>(std::llround(static_cast<double>(totalCount) * ratio));
        if (targetCount == 0) {
            targetCount = 1;
        }
        if (targetCount > totalCount) {
            targetCount = totalCount;
        }

        indices.reserve(targetCount);
        for (size_t k = 0; k < targetCount; k++) {
            double centered = (static_cast<double>(k) + 0.5) * static_cast<double>(totalCount) /
                              static_cast<double>(targetCount);
            size_t idx = static_cast<size_t>(std::floor(centered));
            if (!indices.empty() && idx <= indices.back()) {
                idx = indices.back() + 1;
            }
            if (idx >= totalCount) {
                idx = totalCount - 1;
            }
            indices.push_back(idx);
        }

        return indices;
    }
}

namespace ultraverse::state::v2 {

    void StateChanger::makeCluster() {
        StateChangeReport report(StateChangeReport::MAKE_CLUSTER, _plan);

        StateCluster rowCluster(_plan.keyColumns(), _plan.keyColumnGroups());
        rowCluster.setTransitiveMode(_plan.transitiveRowSelection());

        _columnGraph = std::make_unique<ColumnDependencyGraph>();
        _tableGraph = std::make_unique<TableDependencyGraph>();

        StateRelationshipResolver relationshipResolver(_plan, *_context);
        CachedRelationshipResolver cachedResolver(relationshipResolver, 1000);

        GIDIndexWriter gidIndexWriter(_plan.stateLogPath(), _plan.stateLogName());

        std::mutex graphLock;

        createIntermediateDB();

        if (!_plan.dbDumpPath().empty()) {
            auto load_backup_start = std::chrono::steady_clock::now();
            loadBackup(_intermediateDBName, _plan.dbDumpPath());

            auto dbHandle = _dbHandlePool.take();
            updatePrimaryKeys(dbHandle->get(), 0);
            updateForeignKeys(dbHandle->get(), 0);
            auto load_backup_end = std::chrono::steady_clock::now();

            std::chrono::duration<double> time = load_backup_end - load_backup_start;
            _logger->info("LOAD BACKUP END: {}s elapsed", time.count());
        } else {
            auto dbHandle = _dbHandlePool.take();
            updatePrimaryKeys(dbHandle->get(), 0, _plan.dbName());
            updateForeignKeys(dbHandle->get(), 0, _plan.dbName());
        }

        _tableGraph->addRelationship(_context->foreignKeys);
        rowCluster.normalizeWithResolver(relationshipResolver);

        _reader->open();

        auto phase_main_start = std::chrono::steady_clock::now();
        _logger->info("makeCluster(): building cluster");

        const bool useRowAlias = !_plan.columnAliases().empty();
        if (useRowAlias) {
            _logger->info("makeCluster(): row-alias enabled; processing sequentially");
            while (_reader->nextHeader()) {
                auto header = _reader->txnHeader();
                auto pos = _reader->pos() - sizeof(TransactionHeader);

                _reader->nextTransaction();
                auto transaction = _reader->txnBody();

                gidIndexWriter.append(pos);

                if (!transaction->isRelatedToDatabase(_plan.dbName())) {
                    _logger->trace("skipping transaction #{} because it is not related to database {}",
                                   transaction->gid(), _plan.dbName());
                    continue;
                }

                if (relationshipResolver.addTransaction(*transaction)) {
                    cachedResolver.clearCache();
                }

                rowCluster.insert(transaction, cachedResolver);

                for (auto &query: transaction->queries()) {
                    if (query->flags() & Query::FLAG_IS_PROCCALL_QUERY) {
                        // FIXME: 프로시저 쿼리 어케할려고?
                        continue;
                    }
                    if (query->flags() & Query::FLAG_IS_DDL) {
                        _logger->warn(
                            "DDL statement found in transaction #{}, but this version of ultraverse does not support DDL statement yet",
                            transaction->gid());
                        _logger->warn("DDL query will be skipped: {}", query->statement());
                        continue;
                    }

                    bool isColumnGraphChanged = false;
                    if (!query->readColumns().empty()) {
                        isColumnGraphChanged |= _columnGraph->add(query->readColumns(), READ, _context->foreignKeys);
                    }
                    if (!query->writeColumns().empty()) {
                        isColumnGraphChanged |= _columnGraph->add(query->writeColumns(), WRITE, _context->foreignKeys);
                    }

                    bool isTableGraphChanged =
                        _tableGraph->addRelationship(query->readColumns(), query->writeColumns());

                    if (isColumnGraphChanged) {
                        _logger->info("updating column dependency graph");
                    }

                    if (isTableGraphChanged) {
                        _logger->info("updating table dependency graph");
                    }
                }
            }
        } else {
            TaskExecutor taskExecutor(_plan.threadNum());
            std::queue<std::shared_ptr<std::promise<int>>> tasks;

            while (_reader->nextHeader()) {
                auto header = _reader->txnHeader();
                auto pos = _reader->pos() - sizeof(TransactionHeader);

                _reader->nextTransaction();
                auto transaction = _reader->txnBody();

                gidIndexWriter.append(pos);

                auto promise = taskExecutor.post<int>(
                    [this, &graphLock, &rowCluster, &cachedResolver, transaction]() {
                        if (!transaction->isRelatedToDatabase(_plan.dbName())) {
                            _logger->trace("skipping transaction #{} because it is not related to database {}",
                                           transaction->gid(), _plan.dbName());
                            return 0;
                        }

                        rowCluster.insert(transaction, cachedResolver);

                        for (auto &query: transaction->queries()) {
                            if (query->flags() & Query::FLAG_IS_PROCCALL_QUERY) {
                                // FIXME: 프로시저 쿼리 어케할려고?
                                continue;
                            }
                            if (query->flags() & Query::FLAG_IS_DDL) {
                                _logger->warn(
                                    "DDL statement found in transaction #{}, but this version of ultraverse does not support DDL statement yet",
                                    transaction->gid());
                                _logger->warn("DDL query will be skipped: {}", query->statement());
                                continue;
                            }

                            std::scoped_lock _lock(graphLock);

                            bool isColumnGraphChanged = false;
                            if (!query->readColumns().empty()) {
                                isColumnGraphChanged |= _columnGraph->add(query->readColumns(), READ, _context->foreignKeys);
                            }
                            if (!query->writeColumns().empty()) {
                                isColumnGraphChanged |= _columnGraph->add(query->writeColumns(), WRITE, _context->foreignKeys);
                            }

                            bool isTableGraphChanged =
                                _tableGraph->addRelationship(query->readColumns(), query->writeColumns());

                            if (isColumnGraphChanged) {
                                _logger->info("updating column dependency graph");
                            }

                            if (isTableGraphChanged) {
                                _logger->info("updating table dependency graph");
                            }
                        }

                        return 0;
                    });

                tasks.emplace(std::move(promise));
            }

            while (!tasks.empty()) {
                _logger->info("make_cluster(): {} tasks remaining", tasks.size());
                tasks.front()->get_future().wait();
                tasks.pop();
            }

            taskExecutor.shutdown();
        }

        rowCluster.merge();

        {
            auto phase_main_end = std::chrono::steady_clock::now();
            std::chrono::duration<double> time = phase_main_end - phase_main_start;
            _phase2Time = time.count();
        }

        _logger->info("make_cluster(): main phase {}s", _phase2Time);

        _logger->info("make_cluster(): saving cluster..");
        _clusterStore->save(rowCluster);

        {
            StateLogWriter graphWriter(_plan.stateLogPath(), _plan.stateLogName());
            graphWriter << *_columnGraph;
            graphWriter << *_tableGraph;
        }

        if (_plan.dropIntermediateDB()) {
            dropIntermediateDB();
        }

        if (!_plan.reportPath().empty()) {
            report.writeToJSON(_plan.reportPath());
        }
    }

    StateChanger::ReplayAnalysisResult StateChanger::analyzeReplayPlan(
        StateCluster &rowCluster,
        StateRelationshipResolver &relationshipResolver,
        CachedRelationshipResolver &cachedResolver,
        StateChangeReplayPlan *replayPlan,
        const std::function<bool(gid_t, size_t)> &isRollbackTarget,
        const std::function<std::optional<std::string>(gid_t)> &userQueryPath,
        const std::function<bool(gid_t)> &shouldRevalidateTarget) {
        // Keep counters alive until TaskExecutor has joined on every exit path.
        std::atomic_size_t columnRelatedRowSelected{0};
        std::atomic_size_t columnRelatedRowSkipped{0};
        TaskExecutor taskExecutor(_plan.threadNum());
        std::vector<std::future<gid_t>> replayTasks;
        replayTasks.reserve(1024);
        constexpr size_t kReplayFutureFlushSize = 10000;

        ReplayAnalysisResult result;
        std::unordered_map<gid_t, size_t> queryCounts;
        std::unordered_set<gid_t> skipGids(_plan.skipGids().begin(), _plan.skipGids().end());

        ColumnSet columnTaint;

        _reader->open();
        _reader->seek(0);

        auto flushReplayTasks = [&replayTasks, &result]() {
            for (auto &future : replayTasks) {
                gid_t gid = future.get();
                if (gid != UINT64_MAX) {
                    result.replayGids.push_back(gid);
                }
            }
            replayTasks.clear();
        };

        size_t candidateIndex = 0;
        bool pendingTargetCacheRefresh = false;
        bool hasTargetGid = false;
        gid_t earliestTargetGid = 0;
        std::unordered_set<gid_t> rollbackTargetGids;
        std::unordered_set<gid_t> selectedGidSet;
        bool transitivePropagated = false;

        while (_reader->nextHeader()) {
            auto header = _reader->txnHeader();
            gid_t gid = header->gid;

            _reader->nextTransaction();
            auto transaction = _reader->txnBody();

            if (!isTransactionInScope(_plan, skipGids, gid, *transaction)) {
                continue;
            }

            result.totalCount++;
            size_t queryCount = transaction->queries().size();
            result.totalQueryCount += queryCount;
            queryCounts.emplace(gid, queryCount);

            if (relationshipResolver.addTransaction(*transaction)) {
                cachedResolver.clearCache();
            }

            auto txnColumns = analysis::TaintAnalyzer::collectColumnRW(*transaction);
            ColumnSet txnAccess = txnColumns.read;
            txnAccess.insert(txnColumns.write.begin(), txnColumns.write.end());

            bool rollbackTarget = isRollbackTarget(gid, candidateIndex);
            auto userQueryOpt = userQueryPath ? userQueryPath(gid) : std::nullopt;
            candidateIndex++;

            if (rollbackTarget || userQueryOpt.has_value()) {
                result.selectionCounts["target"]++;
                if (!hasTargetGid || gid < earliestTargetGid) {
                    earliestTargetGid = gid;
                    hasTargetGid = true;
                }
                if (rollbackTarget) {
                    rollbackTargetGids.insert(gid);
                    rowCluster.addRollbackTarget(transaction, cachedResolver, shouldRevalidateTarget(gid));
                    columnTaint.insert(txnColumns.write.begin(), txnColumns.write.end());
                    if (!shouldRevalidateTarget(gid)) {
                        pendingTargetCacheRefresh = true;
                    }
                }

                if (userQueryOpt.has_value()) {
                    auto userQuery = loadUserQuery(userQueryOpt.value());
                    if (!userQuery) {
                        std::ostringstream message;
                        message << "failed to load user query for gid " << gid
                                << " from " << userQueryOpt.value();
                        _logger->error("{}", message.str());
                        throw std::runtime_error(message.str());
                    }
                    userQuery->setGid(gid);
                    userQuery->setTimestamp(transaction->timestamp());
                    rowCluster.addPrependTarget(gid, userQuery, cachedResolver);
                    if (replayPlan != nullptr) {
                        replayPlan->userQueries.emplace(gid, *userQuery);
                    }

                    auto prependColumns = analysis::TaintAnalyzer::collectColumnRW(*userQuery);
                    columnTaint.insert(prependColumns.write.begin(), prependColumns.write.end());
                }

                if (_plan.performBenchInsert()) {
                    auto promise = taskExecutor.post<gid_t>([gid, &rowCluster]() {
                        if (rowCluster.shouldReplay(gid)) {
                            return gid;
                        }
                        return UINT64_MAX;
                    });
                    replayTasks.emplace_back(promise->get_future());
                    if (replayTasks.size() >= kReplayFutureFlushSize) {
                        flushReplayTasks();
                    }
                }

                continue;
            }

            if (pendingTargetCacheRefresh) {
                rowCluster.refreshTargetCache(cachedResolver);
                pendingTargetCacheRefresh = false;
            }

            bool isColumnDependent = analysis::TaintAnalyzer::columnSetsRelated(columnTaint, txnAccess, _context->foreignKeys);
            bool hasKeyColumns = analysis::TaintAnalyzer::hasKeyColumnItems(*transaction, rowCluster, cachedResolver);

            if (isColumnDependent) {
                columnTaint.insert(txnColumns.write.begin(), txnColumns.write.end());
            }

            if (!isColumnDependent && !hasKeyColumns) {
                result.selectionCounts["columnUnrelatedNoKeySkipped"]++;
                continue;
            }

            if (!hasKeyColumns || (isColumnDependent && _plan.disableRowPruning())) {
                result.selectionCounts[!hasKeyColumns ? "columnRelatedNoKeySelected" : "rowPruningDisabledSelected"]++;
                if (_plan.disableRowPruning() || _plan.transitiveRowSelection()) {
                    if (rowCluster.addPropagatedTarget(transaction, cachedResolver)) {
                        transitivePropagated = true;
                    }
                }
                selectedGidSet.insert(gid);
                std::promise<gid_t> immediate;
                auto future = immediate.get_future();
                immediate.set_value(gid);
                replayTasks.emplace_back(std::move(future));
                if (replayTasks.size() >= kReplayFutureFlushSize) {
                    flushReplayTasks();
                }
                continue;
            }

            if (!isColumnDependent) {
                if (!rowCluster.shouldReplay(gid)) {
                    result.selectionCounts["columnUnrelatedRowSkipped"]++;
                    continue;
                }
                result.selectionCounts["columnUnrelatedReconstructionSelected"]++;

                columnTaint.insert(txnColumns.write.begin(), txnColumns.write.end());
                if (_plan.transitiveRowSelection()) {
                    if (rowCluster.addPropagatedTarget(transaction, cachedResolver)) {
                        transitivePropagated = true;
                    }
                }

                selectedGidSet.insert(gid);
                std::promise<gid_t> immediate;
                auto future = immediate.get_future();
                immediate.set_value(gid);
                replayTasks.emplace_back(std::move(future));
                if (replayTasks.size() >= kReplayFutureFlushSize) {
                    flushReplayTasks();
                }
                continue;
            }

            if (_plan.transitiveRowSelection()) {
                if (rowCluster.shouldReplay(gid)) {
                    columnRelatedRowSelected++;
                    if (rowCluster.addPropagatedTarget(transaction, cachedResolver)) {
                        transitivePropagated = true;
                    }
                    selectedGidSet.insert(gid);
                    result.replayGids.push_back(gid);
                } else {
                    columnRelatedRowSkipped++;
                }
                continue;
            }

            auto promise = taskExecutor.post<gid_t>([gid, &rowCluster, &columnRelatedRowSelected, &columnRelatedRowSkipped]() {
                if (rowCluster.shouldReplay(gid)) {
                    columnRelatedRowSelected++;
                    return gid;
                }
                columnRelatedRowSkipped++;
                return UINT64_MAX;
            });
            replayTasks.emplace_back(promise->get_future());
            if (replayTasks.size() >= kReplayFutureFlushSize) {
                flushReplayTasks();
            }
        }

        if (!replayTasks.empty()) {
            flushReplayTasks();
        }

        if (pendingTargetCacheRefresh) {
            rowCluster.refreshTargetCache(cachedResolver);
            pendingTargetCacheRefresh = false;
        }

        for (gid_t g : result.replayGids) {
            selectedGidSet.insert(g);
        }

        if (_plan.transitiveRowSelection() && hasTargetGid && transitivePropagated) {
            bool fixedPointChanged = true;
            while (fixedPointChanged) {
                fixedPointChanged = false;
                _reader->seek(0);

                while (_reader->nextHeader()) {
                    auto header = _reader->txnHeader();
                    gid_t gid = header->gid;

                    _reader->nextTransaction();
                    auto transaction = _reader->txnBody();

                    if (gid < earliestTargetGid) {
                        continue;
                    }
                    if (!isTransactionInScope(_plan, skipGids, gid, *transaction)) {
                        continue;
                    }
                    if (rollbackTargetGids.find(gid) != rollbackTargetGids.end() ||
                        selectedGidSet.find(gid) != selectedGidSet.end()) {
                        continue;
                    }

                    if (rowCluster.shouldReplay(gid)) {
                        selectedGidSet.insert(gid);
                        result.replayGids.push_back(gid);
                        result.selectionCounts["transitiveClosureSelected"]++;

                        auto txnColumns = analysis::TaintAnalyzer::collectColumnRW(*transaction);
                        columnTaint.insert(txnColumns.write.begin(), txnColumns.write.end());
                        if (rowCluster.addPropagatedTarget(transaction, cachedResolver)) {
                            fixedPointChanged = true;
                        }
                    }
                }
            }
        }

        if ((_plan.transitiveRowSelection() || _plan.disableRowPruning()) &&
            hasTargetGid &&
            !selectedGidSet.empty()) {
            std::vector<gid_t> worklist(selectedGidSet.begin(), selectedGidSet.end());
            std::unordered_set<gid_t> inspected;
            inspected.reserve(selectedGidSet.size() * 2);

            while (!worklist.empty()) {
                std::unordered_set<gid_t> currentBatch;
                currentBatch.reserve(worklist.size());
                for (gid_t g : worklist) {
                    if (inspected.insert(g).second) {
                        currentBatch.insert(g);
                    }
                }
                worklist.clear();
                if (currentBatch.empty()) {
                    break;
                }

                std::unordered_set<gid_t> newPrereqs;
                _reader->seek(0);
                while (_reader->nextHeader()) {
                    auto header = _reader->txnHeader();
                    gid_t gid = header->gid;

                    if (currentBatch.find(gid) == currentBatch.end()) {
                        _reader->skipTransaction();
                        continue;
                    }

                    _reader->nextTransaction();
                    auto transaction = _reader->txnBody();
                    if (!transaction) {
                        continue;
                    }

                    auto prereqs = rowCluster.collectPrerequisiteWriters(
                        transaction,
                        earliestTargetGid,
                        gid,
                        cachedResolver
                    );
                    for (gid_t prereqGid : prereqs) {
                        if (rollbackTargetGids.find(prereqGid) != rollbackTargetGids.end()) {
                            continue;
                        }
                        if (selectedGidSet.find(prereqGid) != selectedGidSet.end()) {
                            continue;
                        }
                        newPrereqs.insert(prereqGid);
                    }
                }

                if (newPrereqs.empty()) {
                    break;
                }

                // Filter prerequisites through scope check and add to replay list
                _reader->seek(0);
                while (_reader->nextHeader()) {
                    auto header = _reader->txnHeader();
                    gid_t gid = header->gid;
                    if (newPrereqs.find(gid) == newPrereqs.end()) {
                        _reader->skipTransaction();
                        continue;
                    }
                    _reader->nextTransaction();
                    auto transaction = _reader->txnBody();
                    if (!transaction || !isTransactionInScope(_plan, skipGids, gid, *transaction)) {
                        continue;
                    }
                    if (selectedGidSet.insert(gid).second) {
                        result.replayGids.push_back(gid);
                        result.selectionCounts["prerequisiteWriteSelected"]++;
                        worklist.push_back(gid);
                    }
                }
            }
        }

        taskExecutor.shutdown();

        result.selectionCounts["columnRelatedRowSelected"] = columnRelatedRowSelected.load();
        result.selectionCounts["columnRelatedRowSkipped"] = columnRelatedRowSkipped.load();

        std::sort(result.replayGids.begin(), result.replayGids.end());
        result.replayGids.erase(std::unique(result.replayGids.begin(), result.replayGids.end()),
                                result.replayGids.end());

        for (gid_t gid : result.replayGids) {
            auto it = queryCounts.find(gid);
            if (it != queryCounts.end()) {
                result.replayQueryCount += it->second;
            }
        }

        if (replayPlan != nullptr) {
            replayPlan->gids = result.replayGids;
        }

        return result;
    }

    void StateChanger::bench_prepareRollback() {
        StateChangeReport report(StateChangeReport::PREPARE_AUTO, _plan);

        StateCluster rowCluster(_plan.keyColumns(), _plan.keyColumnGroups());
        rowCluster.setTransitiveMode(_plan.transitiveRowSelection());
        StateRelationshipResolver relationshipResolver(_plan, *_context);
        CachedRelationshipResolver cachedResolver(relationshipResolver, 1000);

        {
            _logger->info("prepare(): loading cluster");
            _clusterStore->load(rowCluster);
            _logger->info("prepare(): loading cluster end");
        }

        {
            auto dbHandle = _dbHandlePool.take();
            updatePrimaryKeys(dbHandle->get(), 0, _plan.dbName());
            updateForeignKeys(dbHandle->get(), 0, _plan.dbName());
        }
        rowCluster.normalizeWithResolver(relationshipResolver);

        std::unordered_set<gid_t> skipGids(_plan.skipGids().begin(), _plan.skipGids().end());

        _reader->open();
        _reader->seek(0);

        size_t totalCount = 0;
        while (_reader->nextHeader()) {
            auto header = _reader->txnHeader();
            gid_t gid = header->gid;
            _reader->nextTransaction();
            auto transaction = _reader->txnBody();

            if (!isTransactionInScope(_plan, skipGids, gid, *transaction)) {
                continue;
            }

            totalCount++;
        }

        auto rollbackIndices = buildAutoRollbackIndices(totalCount, _plan.autoRollbackRatio());
        struct AutoRollbackSelector {
            const std::vector<size_t> &indices;
            size_t next = 0;
            std::vector<gid_t> selected;

            bool select(gid_t gid, size_t candidateIndex) {
                if (next < indices.size() && candidateIndex == indices[next]) {
                    selected.push_back(gid);
                    next++;
                    return true;
                }
                return false;
            }
        };

        AutoRollbackSelector selector { rollbackIndices };
        auto isRollbackTarget = [&selector](gid_t gid, size_t candidateIndex) {
            return selector.select(gid, candidateIndex);
        };
        auto userQueryPath = [](gid_t) -> std::optional<std::string> {
            return std::nullopt;
        };
        auto shouldRevalidate = [](gid_t) {
            return true;
        };

        auto phase_main_start = std::chrono::steady_clock::now();
        auto analysis = analyzeReplayPlan(
            rowCluster,
            relationshipResolver,
            cachedResolver,
            nullptr,
            isRollbackTarget,
            userQueryPath,
            shouldRevalidate
        );
        auto phase_main_end = std::chrono::steady_clock::now();
        std::chrono::duration<double> time = phase_main_end - phase_main_start;
        _phase2Time = time.count();

        report.bench_setRollbackGids(std::set<gid_t>(selector.selected.begin(), selector.selected.end()));
        report.setReplayGidCount(analysis.replayGids.size());
        report.setSelectionCounts(analysis.selectionCounts);
        report.setTotalCount(analysis.totalCount);
        report.setExecutionTime(_phase2Time);

        report.bench_setReplayQueryCount(analysis.replayQueryCount);
        report.bench_setTotalQueryCount(analysis.totalQueryCount);

        if (analysis.totalCount > 0) {
            _logger->info("benchAutoRollback(): {} / {} transactions will be replayed ({}%)",
                          analysis.replayGids.size(),
                          analysis.totalCount,
                          ((double) analysis.replayGids.size() / analysis.totalCount) * 100);
        }
        if (analysis.totalQueryCount > 0) {
            _logger->info("benchAutoRollback(): {} / {} queries will be replayed ({}%)",
                          analysis.replayQueryCount,
                          analysis.totalQueryCount,
                          ((double) analysis.replayQueryCount / analysis.totalQueryCount) * 100);
        }

        if (!_plan.reportPath().empty()) {
            report.writeToJSON(_plan.reportPath());
        }
    }

    void StateChanger::prepare() {
        StateChangeReport report(StateChangeReport::PREPARE, _plan);

        StateCluster rowCluster(_plan.keyColumns(), _plan.keyColumnGroups());
        rowCluster.setTransitiveMode(_plan.transitiveRowSelection());

        StateRelationshipResolver relationshipResolver(_plan, *_context);
        CachedRelationshipResolver cachedResolver(relationshipResolver, 1000);

        StateChangeReplayPlan replayPlan;

        createIntermediateDB();
        report.setIntermediateDBName(_intermediateDBName);


        if (!_plan.dbDumpPath().empty()) {
            auto load_backup_start = std::chrono::steady_clock::now();
            loadBackup(_intermediateDBName, _plan.dbDumpPath());

            auto dbHandle = _dbHandlePool.take();
            updatePrimaryKeys(dbHandle->get(), 0);
            updateForeignKeys(dbHandle->get(), 0);
            auto load_backup_end = std::chrono::steady_clock::now();

            std::chrono::duration<double> time = load_backup_end - load_backup_start;
            _logger->info("LOAD BACKUP END: {}s elapsed", time.count());
            report.setSQLLoadTime(time.count());
        } else {
            auto dbHandle = _dbHandlePool.take();
            updatePrimaryKeys(dbHandle->get(), 0, _plan.dbName());
            updateForeignKeys(dbHandle->get(), 0, _plan.dbName());
        }

        {
            _logger->info("prepare(): loading cluster");
            _clusterStore->load(rowCluster);
            _logger->info("prepare(): loading cluster end");
        }
        rowCluster.normalizeWithResolver(relationshipResolver);

        auto phase_main_start = std::chrono::steady_clock::now();

        auto isRollbackTarget = [this](gid_t gid, size_t) {
            return _plan.isRollbackGid(gid);
        };
        auto userQueryPath = [this](gid_t gid) -> std::optional<std::string> {
            auto it = _plan.userQueries().find(gid);
            if (it == _plan.userQueries().end()) {
                return std::nullopt;
            }
            return it->second;
        };
        auto shouldRevalidate = [this](gid_t gid) {
            gid_t nextGid = gid + 1;
            return !_plan.isRollbackGid(nextGid) && !_plan.hasUserQuery(nextGid);
        };

        auto analysis = analyzeReplayPlan(
            rowCluster,
            relationshipResolver,
            cachedResolver,
            &replayPlan,
            isRollbackTarget,
            userQueryPath,
            shouldRevalidate
        );

        {
            auto phase_main_end = std::chrono::steady_clock::now();
            std::chrono::duration<double> time = phase_main_end - phase_main_start;
            _phase2Time = time.count();
        }

        replayPlan.rollbackGids = _plan.rollbackGids();
        std::sort(replayPlan.rollbackGids.begin(), replayPlan.rollbackGids.end());
        replayPlan.rollbackGids.erase(std::unique(replayPlan.rollbackGids.begin(), replayPlan.rollbackGids.end()),
                                      replayPlan.rollbackGids.end());

        report.setReplayGidCount(analysis.replayGids.size());
        report.setSelectionCounts(analysis.selectionCounts);
        report.setTotalCount(analysis.totalCount);
        report.setExecutionTime(_phase2Time);

        auto replayCountValue = analysis.replayGids.size();
        if (analysis.totalCount > 0) {
            _logger->info("prepare(): {} / {} transactions will be replayed ({}%)",
                          replayCountValue,
                          analysis.totalCount,
                          ((double) replayCountValue / analysis.totalCount) * 100);
        }
        // rowCluster.describe();

        _logger->info("prepare(): main phase {}s", _phase2Time);

        if (_plan.dropIntermediateDB()) {
            dropIntermediateDB();
        }

        auto replaceQueries = rowCluster.generateReplaceQuery(
            _plan.dbName(),
            "__INTERMEDIATE_DB__",
            cachedResolver,
            _context->foreignKeys,
            _plan.columnAliases()
        );
        _plan.setReplaceQueries(replaceQueries);
        replayPlan.replaceQueries = replaceQueries;
        _logger->debug("prepare(): generated replace queries (use __INTERMEDIATE_DB__ placeholder)");

        std::ostringstream replaceQueryStream;
        for (const auto &statement : replaceQueries) {
            if (statement.empty()) {
                continue;
            }
            replaceQueryStream << statement << ";\n";
        }
        report.setReplaceQuery(replaceQueryStream.str());

        const std::string replayPlanPath = _plan.stateLogPath() + "/" + _plan.stateLogName() + ".ultreplayplan";
        _logger->info("prepare(): writing replay plan to {}", replayPlanPath);
        replayPlan.save(replayPlanPath);

        if (_closeStandardFds) {
            close(STDIN_FILENO);
            close(STDOUT_FILENO);
            close(STDERR_FILENO);
        }

        if (!_plan.reportPath().empty()) {
            report.writeToJSON(_plan.reportPath());
        }
    }

    void StateChanger::prepareCommon() {
        StateChangeReport report(StateChangeReport::PREPARE_COMMON, _plan);

        StateCluster rowCluster(_plan.keyColumns(), _plan.keyColumnGroups());
        StateRelationshipResolver relationshipResolver(_plan, *_context);
        CachedRelationshipResolver cachedResolver(relationshipResolver, 1000);

        {
            auto dbHandle = _dbHandlePool.take();
            updatePrimaryKeys(dbHandle->get(), 0, _plan.dbName());
            updateForeignKeys(dbHandle->get(), 0, _plan.dbName());
        }

        {
            _logger->info("prepareCommon(): loading cluster");
            _clusterStore->load(rowCluster);
            _logger->info("prepareCommon(): loading cluster end");
        }
        rowCluster.normalizeWithResolver(relationshipResolver);

        auto phase_main_start = std::chrono::steady_clock::now();

        _reader->open();
        _reader->seek(0);

        PrepareCommonSummary summary;
        summary.dbName = _plan.dbName();

        std::unordered_map<std::string, uint32_t> colToId;
        std::unordered_map<std::string, uint32_t> keyColToId;
        std::vector<std::unordered_map<StateRange, uint32_t>> rangeToIdByKeyCol;

        auto internColumn = [&](const std::string &col) -> uint32_t {
            auto it = colToId.find(col);
            if (it != colToId.end()) {
                return it->second;
            }
            const auto id = static_cast<uint32_t>(summary.columnDict.size());
            summary.columnDict.push_back(col);
            colToId.emplace(col, id);
            return id;
        };

        auto internKeyColumn = [&](const std::string &col) -> uint32_t {
            auto it = keyColToId.find(col);
            if (it != keyColToId.end()) {
                return it->second;
            }
            const auto id = static_cast<uint32_t>(summary.keyColumnDict.size());
            summary.keyColumnDict.push_back(col);
            keyColToId.emplace(col, id);
            rangeToIdByKeyCol.emplace_back();
            return id;
        };

        auto internRange = [&](uint32_t kcid, const StateRange &range) -> uint32_t {
            auto &rmap = rangeToIdByKeyCol[kcid];
            auto it = rmap.find(range);
            if (it != rmap.end()) {
                return it->second;
            }
            const auto rid = static_cast<uint32_t>(summary.rangeDict.size());
            summary.rangeDict.emplace_back(kcid, range);
            rmap.emplace(range, rid);
            return rid;
        };

        while (_reader->nextHeader()) {
            auto header = _reader->txnHeader();
            gid_t gid = header->gid;

            _reader->nextTransaction();
            auto transaction = _reader->txnBody();
            if (!transaction || !transaction->isRelatedToDatabase(_plan.dbName())) {
                continue;
            }

            if (relationshipResolver.addTransaction(*transaction)) {
                cachedResolver.clearCache();
            }

            auto txnColumns = analysis::TaintAnalyzer::collectColumnRW(*transaction);
            bool hasKeyColumns = analysis::TaintAnalyzer::hasKeyColumnItems(*transaction, rowCluster, cachedResolver);
            auto readKeyRanges = rowCluster.extractReadKeyRanges(*transaction, cachedResolver);
            auto mutatedKeyRanges = rowCluster.extractMutatedKeyRanges(*transaction, cachedResolver);

            PrepareCommonTxnEntry entry;
            entry.gid = gid;
            entry.timestamp = transaction->timestamp();
            entry.queryCount = static_cast<uint32_t>(transaction->queries().size());
            entry.setHasKeyColumns(hasKeyColumns);

            entry.readColOffset = static_cast<uint32_t>(summary.allReadColIds.size());
            for (const auto &col : txnColumns.read) {
                summary.allReadColIds.push_back(internColumn(col));
            }
            entry.readColLen = static_cast<uint32_t>(summary.allReadColIds.size()) - entry.readColOffset;

            entry.writeColOffset = static_cast<uint32_t>(summary.allWriteColIds.size());
            for (const auto &col : txnColumns.write) {
                summary.allWriteColIds.push_back(internColumn(col));
            }
            entry.writeColLen = static_cast<uint32_t>(summary.allWriteColIds.size()) - entry.writeColOffset;

            entry.readRangeOffset = static_cast<uint32_t>(summary.allReadRangeIds.size());
            for (const auto &pair : readKeyRanges) {
                const uint32_t kcid = internKeyColumn(pair.first);
                for (const auto &range : pair.second) {
                    summary.allReadRangeIds.push_back(internRange(kcid, range));
                }
            }
            entry.readRangeLen = static_cast<uint32_t>(summary.allReadRangeIds.size()) - entry.readRangeOffset;

            entry.mutatedRangeOffset = static_cast<uint32_t>(summary.allMutatedRangeIds.size());
            for (const auto &pair : mutatedKeyRanges) {
                const uint32_t kcid = internKeyColumn(pair.first);
                for (const auto &range : pair.second) {
                    summary.allMutatedRangeIds.push_back(internRange(kcid, range));
                }
            }
            entry.mutatedRangeLen = static_cast<uint32_t>(summary.allMutatedRangeIds.size()) - entry.mutatedRangeOffset;

            summary.txns.push_back(entry);
        }

        const std::string commonPath = _plan.stateLogPath() + "/" + _plan.stateLogName() + ".ultprepcommon";
        _logger->info("prepareCommon(): saving {} transactions ({} columns, {} key columns, {} unique ranges) to {}",
                      summary.txns.size(), summary.columnDict.size(), summary.keyColumnDict.size(),
                      summary.rangeDict.size(), commonPath);
        summary.save(commonPath);

        {
            auto phase_main_end = std::chrono::steady_clock::now();
            std::chrono::duration<double> time = phase_main_end - phase_main_start;
            _phase2Time = time.count();
        }

        _logger->info("prepareCommon(): main phase {}s", _phase2Time);

        report.setTotalCount(summary.txns.size());
        report.setExecutionTime(_phase2Time);

        if (_closeStandardFds) {
            close(STDIN_FILENO);
            close(STDOUT_FILENO);
            close(STDERR_FILENO);
        }

        if (!_plan.reportPath().empty()) {
            report.writeToJSON(_plan.reportPath());
        }
    }

    StateChanger::ReplayAnalysisResult StateChanger::analyzeReplayPlanFromCommon(
        const PrepareCommonSummary &summary,
        StateCluster &rowCluster,
        CachedRelationshipResolver &cachedResolver,
        StateChangeReplayPlan *replayPlan,
        const std::function<bool(gid_t, size_t)> &isRollbackTarget,
        const std::function<std::optional<std::string>(gid_t)> &userQueryPath,
        const std::function<bool(gid_t)> &shouldRevalidateTarget) {
        if (!summary.dbName.empty() && summary.dbName != _plan.dbName()) {
            throw std::runtime_error(
                "prepare-common db mismatch: summary is for '" + summary.dbName +
                "' but plan is for '" + _plan.dbName() + "'");
        }

        ReplayAnalysisResult result;
        std::unordered_map<gid_t, size_t> gidToSummaryIdx;
        gidToSummaryIdx.reserve(summary.txns.size());
        for (size_t i = 0; i < summary.txns.size(); i++) {
            gidToSummaryIdx.emplace(summary.txns[i].gid, i);
        }

        std::unordered_set<gid_t> skipGids(_plan.skipGids().begin(), _plan.skipGids().end());
        auto isGidInScope = [this, &skipGids](gid_t gid) {
            if (_plan.hasGidRange()) {
                if (gid < _plan.startGid() || gid > _plan.endGid()) {
                    return false;
                }
            }
            if (!skipGids.empty() && skipGids.find(gid) != skipGids.end()) {
                return false;
            }
            return true;
        };

        const size_t numCols = summary.columnDict.size();
        std::unordered_map<std::string, uint32_t> colToId;
        colToId.reserve(numCols);
        for (size_t i = 0; i < numCols; i++) {
            colToId.emplace(summary.columnDict[i], static_cast<uint32_t>(i));
        }

        std::vector<std::vector<uint32_t>> relatedCols(numCols);
        for (size_t i = 0; i < numCols; i++) {
            relatedCols[i].push_back(static_cast<uint32_t>(i));
            for (size_t j = i + 1; j < numCols; j++) {
                if (analysis::TaintAnalyzer::isColumnRelated(
                        summary.columnDict[i], summary.columnDict[j], _context->foreignKeys)) {
                    relatedCols[i].push_back(static_cast<uint32_t>(j));
                    relatedCols[j].push_back(static_cast<uint32_t>(i));
                }
            }
        }

        std::vector<uint8_t> taintedColIds(numCols, 0);
        std::vector<uint8_t> taintedByRelated(numCols, 0);
        std::unordered_set<std::string> taintedExtraNames;

        auto markTaintedId = [&](uint32_t cid) {
            if (cid >= numCols || taintedColIds[cid]) {
                return;
            }
            taintedColIds[cid] = 1;
            for (uint32_t rel : relatedCols[cid]) {
                taintedByRelated[rel] = 1;
            }
        };

        auto markTaintedName = [&](const std::string &colName) {
            auto it = colToId.find(colName);
            if (it != colToId.end()) {
                markTaintedId(it->second);
                return;
            }
            if (!taintedExtraNames.insert(colName).second) {
                return;
            }
            for (size_t j = 0; j < numCols; j++) {
                if (!taintedByRelated[j] &&
                    analysis::TaintAnalyzer::isColumnRelated(colName, summary.columnDict[j], _context->foreignKeys)) {
                    taintedByRelated[j] = 1;
                }
            }
        };

        // O(1) per-unique-range propagation deduplication
        std::vector<uint8_t> propagatedRangeSeen(summary.rangeDict.size(), 0);
        auto propagateMutatedRanges = [&](const PrepareCommonTxnEntry &txn) -> bool {
            bool added = false;
            const uint32_t begin = txn.mutatedRangeOffset;
            const uint32_t end = begin + txn.mutatedRangeLen;
            for (uint32_t i = begin; i < end; i++) {
                const uint32_t rid = summary.allMutatedRangeIds[i];
                if (rid >= summary.rangeDict.size() || propagatedRangeSeen[rid]) {
                    continue;
                }
                propagatedRangeSeen[rid] = 1;
                const auto &rEntry = summary.rangeDict[rid];
                if (rEntry.first < summary.keyColumnDict.size()) {
                    if (rowCluster.addPropagatedTargetRange(
                            summary.keyColumnDict[rEntry.first], rEntry.second, cachedResolver)) {
                        added = true;
                    }
                }
            }
            return added;
        };

        bool readerOpened = false;
        auto loadTargetTransaction = [&](gid_t gid) -> std::shared_ptr<Transaction> {
            if (!readerOpened) {
                _reader->open();
                readerOpened = true;
            }
            if (!_reader->seekGid(gid) || !_reader->nextHeader() || !_reader->nextTransaction()) {
                throw std::runtime_error("prepareUnique(): failed to load rollback target transaction #" + std::to_string(gid));
            }
            auto txn = _reader->txnBody();
            if (!txn || txn->gid() != gid) {
                throw std::runtime_error("prepareUnique(): gid mismatch when seeking target transaction #" + std::to_string(gid));
            }
            return txn;
        };

        size_t columnRelatedRowSelected = 0;
        size_t columnRelatedRowSkipped = 0;
        size_t candidateIndex = 0;
        bool pendingTargetCacheRefresh = false;
        bool hasTargetGid = false;
        gid_t earliestTargetGid = 0;
        std::unordered_set<gid_t> rollbackTargetGids;
        std::unordered_set<gid_t> selectedGidSet;
        selectedGidSet.reserve(4096);
        bool transitivePropagated = false;

        for (const auto &txn : summary.txns) {
            const gid_t gid = txn.gid;
            if (!isGidInScope(gid)) {
                continue;
            }

            result.totalCount++;
            result.totalQueryCount += txn.queryCount;

            bool rollbackTarget = isRollbackTarget(gid, candidateIndex);
            auto userQueryOpt = userQueryPath ? userQueryPath(gid) : std::nullopt;
            candidateIndex++;

            if (rollbackTarget || userQueryOpt.has_value()) {
                result.selectionCounts["target"]++;
                if (!hasTargetGid || gid < earliestTargetGid) {
                    earliestTargetGid = gid;
                    hasTargetGid = true;
                }
                if (rollbackTarget) {
                    rollbackTargetGids.insert(gid);
                    auto targetTxn = loadTargetTransaction(gid);
                    rowCluster.addRollbackTarget(targetTxn, cachedResolver, shouldRevalidateTarget(gid));
                    for (uint32_t i = txn.writeColOffset; i < txn.writeColOffset + txn.writeColLen; i++) {
                        markTaintedId(summary.allWriteColIds[i]);
                    }
                    if (!shouldRevalidateTarget(gid)) {
                        pendingTargetCacheRefresh = true;
                    }
                }

                if (userQueryOpt.has_value()) {
                    auto userQuery = loadUserQuery(userQueryOpt.value());
                    if (!userQuery) {
                        std::ostringstream message;
                        message << "failed to load user query for gid " << gid
                                << " from " << userQueryOpt.value();
                        _logger->error("{}", message.str());
                        throw std::runtime_error(message.str());
                    }
                    userQuery->setGid(gid);
                    userQuery->setTimestamp(txn.timestamp);
                    rowCluster.addPrependTarget(gid, userQuery, cachedResolver);
                    if (replayPlan != nullptr) {
                        replayPlan->userQueries.emplace(gid, *userQuery);
                    }

                    auto prependColumns = analysis::TaintAnalyzer::collectColumnRW(*userQuery);
                    for (const auto &col : prependColumns.write) {
                        markTaintedName(col);
                    }
                }

                if (_plan.performBenchInsert() && rowCluster.shouldReplay(gid)) {
                    result.replayGids.push_back(gid);
                }

                continue;
            }

            if (pendingTargetCacheRefresh) {
                rowCluster.refreshTargetCache(cachedResolver);
                pendingTargetCacheRefresh = false;
            }

            bool isColumnDependent = false;
            for (uint32_t i = txn.readColOffset; i < txn.readColOffset + txn.readColLen; i++) {
                const uint32_t cid = summary.allReadColIds[i];
                if (cid < numCols && taintedByRelated[cid]) {
                    isColumnDependent = true;
                    break;
                }
            }
            if (!isColumnDependent) {
                for (uint32_t i = txn.writeColOffset; i < txn.writeColOffset + txn.writeColLen; i++) {
                    const uint32_t cid = summary.allWriteColIds[i];
                    if (cid < numCols && taintedByRelated[cid]) {
                        isColumnDependent = true;
                        break;
                    }
                }
            }

            const bool hasKeyColumns = txn.hasKeyColumns();

            if (isColumnDependent) {
                for (uint32_t i = txn.writeColOffset; i < txn.writeColOffset + txn.writeColLen; i++) {
                    markTaintedId(summary.allWriteColIds[i]);
                }
            }

            if (!isColumnDependent && !hasKeyColumns) {
                result.selectionCounts["columnUnrelatedNoKeySkipped"]++;
                continue;
            }

            if (!hasKeyColumns || (isColumnDependent && _plan.disableRowPruning())) {
                result.selectionCounts[!hasKeyColumns ? "columnRelatedNoKeySelected" : "rowPruningDisabledSelected"]++;
                if (_plan.disableRowPruning() || _plan.transitiveRowSelection()) {
                    if (propagateMutatedRanges(txn)) {
                        transitivePropagated = true;
                    }
                }
                selectedGidSet.insert(gid);
                result.replayGids.push_back(gid);
                continue;
            }

            if (!isColumnDependent) {
                if (!rowCluster.shouldReplay(gid)) {
                    result.selectionCounts["columnUnrelatedRowSkipped"]++;
                    continue;
                }
                result.selectionCounts["columnUnrelatedReconstructionSelected"]++;

                for (uint32_t i = txn.writeColOffset; i < txn.writeColOffset + txn.writeColLen; i++) {
                    markTaintedId(summary.allWriteColIds[i]);
                }
                if (_plan.transitiveRowSelection()) {
                    if (propagateMutatedRanges(txn)) {
                        transitivePropagated = true;
                    }
                }

                selectedGidSet.insert(gid);
                result.replayGids.push_back(gid);
                continue;
            }

            if (rowCluster.shouldReplay(gid)) {
                columnRelatedRowSelected++;
                if (_plan.transitiveRowSelection()) {
                    if (propagateMutatedRanges(txn)) {
                        transitivePropagated = true;
                    }
                }
                selectedGidSet.insert(gid);
                result.replayGids.push_back(gid);
            } else {
                columnRelatedRowSkipped++;
            }
        }

        if (pendingTargetCacheRefresh) {
            rowCluster.refreshTargetCache(cachedResolver);
            pendingTargetCacheRefresh = false;
        }

        if (_plan.transitiveRowSelection() && hasTargetGid && transitivePropagated) {
            bool fixedPointChanged = true;
            while (fixedPointChanged) {
                fixedPointChanged = false;
                for (const auto &txn : summary.txns) {
                    const gid_t gid = txn.gid;
                    if (gid < earliestTargetGid) {
                        continue;
                    }
                    if (!isGidInScope(gid)) {
                        continue;
                    }
                    if (rollbackTargetGids.find(gid) != rollbackTargetGids.end() ||
                        selectedGidSet.find(gid) != selectedGidSet.end()) {
                        continue;
                    }

                    if (rowCluster.shouldReplay(gid)) {
                        selectedGidSet.insert(gid);
                        result.replayGids.push_back(gid);
                        result.selectionCounts["transitiveClosureSelected"]++;

                        for (uint32_t i = txn.writeColOffset; i < txn.writeColOffset + txn.writeColLen; i++) {
                            markTaintedId(summary.allWriteColIds[i]);
                        }
                        if (propagateMutatedRanges(txn)) {
                            fixedPointChanged = true;
                        }
                    }
                }
            }
        }

        // O(|V| + |E|) watermark-memoized prerequisite writer collection:
        // Each unique rangeId's writers are fetched at most once from StateCluster and each
        // (rangeId, writerGid) edge is inspected at most once via maxGidChecked watermarks.
        if ((_plan.transitiveRowSelection() || _plan.disableRowPruning()) &&
            hasTargetGid &&
            !selectedGidSet.empty()) {
            const auto &groups = rowCluster.resolvedKeyColumnGroups();
            const auto &groupIsComposite = rowCluster.resolvedGroupIsComposite();

            // Map each keyColumnDict index -> (groupIndex, isComposite)
            std::vector<int> kcidToGroup(summary.keyColumnDict.size(), -1);
            std::vector<uint8_t> kcidIsComposite(summary.keyColumnDict.size(), 0);
            std::vector<std::vector<uint32_t>> compositeGroupKcids(groups.size());

            std::unordered_map<std::string, uint32_t> kcolToId;
            for (size_t i = 0; i < summary.keyColumnDict.size(); i++) {
                kcolToId.emplace(summary.keyColumnDict[i], static_cast<uint32_t>(i));
            }
            for (size_t gi = 0; gi < groups.size(); gi++) {
                const bool isComp = gi < groupIsComposite.size() && groupIsComposite[gi];
                for (const auto &col : groups[gi]) {
                    auto it = kcolToId.find(col);
                    if (it != kcolToId.end()) {
                        kcidToGroup[it->second] = static_cast<int>(gi);
                        kcidIsComposite[it->second] = isComp ? 1 : 0;
                        if (isComp) {
                            compositeGroupKcids[gi].push_back(it->second);
                        }
                    }
                }
            }

            const size_t numRanges = summary.rangeDict.size();
            std::vector<uint8_t> writersLoaded(numRanges, 0);
            std::vector<std::vector<gid_t>> writersCache(numRanges);
            std::vector<uint8_t> rangeChecked(numRanges, 0);
            std::vector<gid_t> rangeMaxGidChecked(numRanges, 0);

            auto getCachedWriters = [&](uint32_t rid) -> const std::vector<gid_t> & {
                if (!writersLoaded[rid]) {
                    writersLoaded[rid] = 1;
                    const auto &rEntry = summary.rangeDict[rid];
                    if (rEntry.first < summary.keyColumnDict.size()) {
                        writersCache[rid] = rowCluster.getWritersForRange(
                            summary.keyColumnDict[rEntry.first], rEntry.second, earliestTargetGid);
                    }
                }
                return writersCache[rid];
            };

            std::vector<gid_t> worklist(selectedGidSet.begin(), selectedGidSet.end());
            std::unordered_set<gid_t> inspected;
            inspected.reserve(selectedGidSet.size() * 2);

            auto addPrereq = [&](gid_t prereqGid) {
                if (rollbackTargetGids.find(prereqGid) != rollbackTargetGids.end()) {
                    return;
                }
                if (selectedGidSet.find(prereqGid) != selectedGidSet.end()) {
                    return;
                }
                if (!isGidInScope(prereqGid) || gidToSummaryIdx.find(prereqGid) == gidToSummaryIdx.end()) {
                    return;
                }
                if (selectedGidSet.insert(prereqGid).second) {
                    result.replayGids.push_back(prereqGid);
                    result.selectionCounts["prerequisiteWriteSelected"]++;
                    worklist.push_back(prereqGid);
                }
            };

            // Cache for composite group prerequisite intersections: key = packed (groupIdx, sorted rids)
            struct CompCacheEntry {
                bool loaded = false;
                bool checked = false;
                gid_t maxGidChecked = 0;
                std::vector<gid_t> writers;
            };
            std::unordered_map<std::string, CompCacheEntry> compCache;

            while (!worklist.empty()) {
                gid_t gid = worklist.back();
                worklist.pop_back();
                if (!inspected.insert(gid).second) {
                    continue;
                }
                if (gid <= earliestTargetGid) {
                    continue;
                }

                auto idxIt = gidToSummaryIdx.find(gid);
                if (idxIt == gidToSummaryIdx.end()) {
                    continue;
                }
                const auto &txn = summary.txns[idxIt->second];
                if (txn.readRangeLen == 0) {
                    continue;
                }

                bool hasCompositeRead = false;
                const uint32_t rBegin = txn.readRangeOffset;
                const uint32_t rEnd = rBegin + txn.readRangeLen;

                for (uint32_t i = rBegin; i < rEnd; i++) {
                    const uint32_t rid = summary.allReadRangeIds[i];
                    if (rid >= numRanges) {
                        continue;
                    }
                    const uint32_t kcid = summary.rangeDict[rid].first;
                    if (kcid >= kcidIsComposite.size() || kcidToGroup[kcid] < 0) {
                        continue;
                    }
                    if (kcidIsComposite[kcid]) {
                        hasCompositeRead = true;
                        continue;
                    }

                    // Single-column key: watermark-memoized O(|V|+|E|) scan
                    if (rangeChecked[rid] && gid <= rangeMaxGidChecked[rid]) {
                        continue;
                    }
                    const gid_t lowerBoundGid = rangeChecked[rid] ? rangeMaxGidChecked[rid] : earliestTargetGid;
                    rangeChecked[rid] = 1;
                    rangeMaxGidChecked[rid] = gid;

                    const auto &writers = getCachedWriters(rid);
                    if (writers.empty()) {
                        continue;
                    }
                    auto it = std::lower_bound(writers.begin(), writers.end(), lowerBoundGid);
                    for (; it != writers.end() && *it < gid; ++it) {
                        addPrereq(*it);
                    }
                }

                if (hasCompositeRead) {
                    for (size_t gi = 0; gi < groups.size(); gi++) {
                        if (gi >= groupIsComposite.size() || !groupIsComposite[gi] || compositeGroupKcids[gi].size() != groups[gi].size()) {
                            continue;
                        }
                        const auto &reqKcids = compositeGroupKcids[gi];
                        std::vector<std::vector<uint32_t>> ridsPerCol(reqKcids.size());
                        for (uint32_t i = rBegin; i < rEnd; i++) {
                            const uint32_t rid = summary.allReadRangeIds[i];
                            if (rid >= numRanges) {
                                continue;
                            }
                            const uint32_t kcid = summary.rangeDict[rid].first;
                            if (kcid >= kcidToGroup.size() || kcidToGroup[kcid] != static_cast<int>(gi)) {
                                continue;
                            }
                            for (size_t c = 0; c < reqKcids.size(); c++) {
                                if (reqKcids[c] == kcid) {
                                    ridsPerCol[c].push_back(rid);
                                    break;
                                }
                            }
                        }

                        bool allPresent = true;
                        for (auto &vec : ridsPerCol) {
                            if (vec.empty()) {
                                allPresent = false;
                                break;
                            }
                            std::sort(vec.begin(), vec.end());
                            vec.erase(std::unique(vec.begin(), vec.end()), vec.end());
                        }
                        if (!allPresent) {
                            continue;
                        }

                        // Build compact cache key for this composite group's read rids
                        std::string compKey;
                        compKey.reserve(32);
                        compKey.append(reinterpret_cast<const char *>(&gi), sizeof(gi));
                        for (const auto &vec : ridsPerCol) {
                            const uint32_t sz = static_cast<uint32_t>(vec.size());
                            compKey.append(reinterpret_cast<const char *>(&sz), sizeof(sz));
                            compKey.append(reinterpret_cast<const char *>(vec.data()), sz * sizeof(uint32_t));
                        }

                        auto &ce = compCache[compKey];
                        if (ce.checked && gid <= ce.maxGidChecked) {
                            continue;
                        }
                        if (!ce.loaded) {
                            ce.loaded = true;
                            std::vector<gid_t> intersection;
                            bool first = true;
                            for (const auto &vec : ridsPerCol) {
                                std::vector<gid_t> colUnion;
                                if (vec.size() == 1) {
                                    colUnion = getCachedWriters(vec[0]);
                                } else {
                                    std::unordered_set<gid_t> u;
                                    for (uint32_t rid : vec) {
                                        const auto &w = getCachedWriters(rid);
                                        u.insert(w.begin(), w.end());
                                    }
                                    colUnion.assign(u.begin(), u.end());
                                    std::sort(colUnion.begin(), colUnion.end());
                                }
                                if (first) {
                                    intersection = std::move(colUnion);
                                    first = false;
                                } else {
                                    std::vector<gid_t> next;
                                    next.reserve(std::min(intersection.size(), colUnion.size()));
                                    std::set_intersection(
                                        intersection.begin(), intersection.end(),
                                        colUnion.begin(), colUnion.end(),
                                        std::back_inserter(next)
                                    );
                                    intersection = std::move(next);
                                }
                                if (intersection.empty()) {
                                    break;
                                }
                            }
                            ce.writers = std::move(intersection);
                        }

                        const gid_t lowerBoundGid = ce.checked ? ce.maxGidChecked : earliestTargetGid;
                        ce.checked = true;
                        ce.maxGidChecked = gid;

                        if (!ce.writers.empty()) {
                            auto it = std::lower_bound(ce.writers.begin(), ce.writers.end(), lowerBoundGid);
                            for (; it != ce.writers.end() && *it < gid; ++it) {
                                addPrereq(*it);
                            }
                        }
                    }
                }
            }
        }

        result.selectionCounts["columnRelatedRowSelected"] = columnRelatedRowSelected;
        result.selectionCounts["columnRelatedRowSkipped"] = columnRelatedRowSkipped;

        std::sort(result.replayGids.begin(), result.replayGids.end());
        result.replayGids.erase(std::unique(result.replayGids.begin(), result.replayGids.end()),
                                result.replayGids.end());

        for (gid_t gid : result.replayGids) {
            auto it = gidToSummaryIdx.find(gid);
            if (it != gidToSummaryIdx.end()) {
                result.replayQueryCount += summary.txns[it->second].queryCount;
            }
        }

        if (replayPlan != nullptr) {
            replayPlan->gids = result.replayGids;
        }

        return result;
    }

    StateChanger::ReplayAnalysisResult StateChanger::runPrepareUniqueCore(
        StateChangeReplayPlan &replayPlan,
        double &elapsedSeconds) {
        auto phase_main_start = std::chrono::steady_clock::now();

        StateCluster rowCluster(_plan.keyColumns(), _plan.keyColumnGroups());
        rowCluster.setTransitiveMode(_plan.transitiveRowSelection());

        StateRelationshipResolver relationshipResolver(_plan, *_context);
        CachedRelationshipResolver cachedResolver(relationshipResolver, 1000);

        {
            _logger->info("prepareUnique(): loading cluster");
            _clusterStore->load(rowCluster);
            _logger->info("prepareUnique(): loading cluster end");
        }
        rowCluster.normalizeWithResolver(relationshipResolver);

        const std::string commonPath = _plan.stateLogPath() + "/" + _plan.stateLogName() + ".ultprepcommon";
        _logger->info("prepareUnique(): loading prepare-common summary from {}", commonPath);
        auto summary = PrepareCommonSummary::load(commonPath);
        _logger->info("prepareUnique(): loaded {} transactions from prepare-common summary", summary.txns.size());

        auto isRollbackTarget = [this](gid_t gid, size_t) {
            return _plan.isRollbackGid(gid);
        };
        auto userQueryPath = [this](gid_t gid) -> std::optional<std::string> {
            auto it = _plan.userQueries().find(gid);
            if (it == _plan.userQueries().end()) {
                return std::nullopt;
            }
            return it->second;
        };
        auto shouldRevalidate = [this](gid_t gid) {
            gid_t nextGid = gid + 1;
            return !_plan.isRollbackGid(nextGid) && !_plan.hasUserQuery(nextGid);
        };

        auto analysis = analyzeReplayPlanFromCommon(
            summary,
            rowCluster,
            cachedResolver,
            &replayPlan,
            isRollbackTarget,
            userQueryPath,
            shouldRevalidate
        );

        auto replaceQueries = rowCluster.generateReplaceQuery(
            _plan.dbName(),
            "__INTERMEDIATE_DB__",
            cachedResolver,
            _context->foreignKeys,
            _plan.columnAliases()
        );
        _plan.setReplaceQueries(replaceQueries);
        replayPlan.replaceQueries = replaceQueries;

        replayPlan.rollbackGids = _plan.rollbackGids();
        std::sort(replayPlan.rollbackGids.begin(), replayPlan.rollbackGids.end());
        replayPlan.rollbackGids.erase(std::unique(replayPlan.rollbackGids.begin(), replayPlan.rollbackGids.end()),
                                      replayPlan.rollbackGids.end());

        const std::string replayPlanPath = _plan.stateLogPath() + "/" + _plan.stateLogName() + ".ultreplayplan";
        _logger->info("prepareUnique(): writing replay plan to {}", replayPlanPath);
        replayPlan.save(replayPlanPath);

        auto phase_main_end = std::chrono::steady_clock::now();
        std::chrono::duration<double> time = phase_main_end - phase_main_start;
        elapsedSeconds = time.count();

        auto replayCountValue = analysis.replayGids.size();
        if (analysis.totalCount > 0) {
            _logger->info("prepareUnique(): {} / {} transactions will be replayed ({}%)",
                          replayCountValue,
                          analysis.totalCount,
                          ((double) replayCountValue / analysis.totalCount) * 100);
        }
        _logger->info("prepareUnique(): total {}s", elapsedSeconds);

        return analysis;
    }

    void StateChanger::prepareUnique() {
        StateChangeReport report(StateChangeReport::PREPARE_UNIQUE, _plan);

        {
            auto dbHandle = _dbHandlePool.take();
            updatePrimaryKeys(dbHandle->get(), 0, _plan.dbName());
            updateForeignKeys(dbHandle->get(), 0, _plan.dbName());
        }

        StateChangeReplayPlan replayPlan;
        double elapsedSeconds = 0.0;
        auto analysis = runPrepareUniqueCore(replayPlan, elapsedSeconds);
        _phase2Time = elapsedSeconds;

        report.setReplayGidCount(analysis.replayGids.size());
        report.setSelectionCounts(analysis.selectionCounts);
        report.setTotalCount(analysis.totalCount);
        report.setExecutionTime(_phase2Time);

        std::ostringstream replaceQueryStream;
        for (const auto &statement : replayPlan.replaceQueries) {
            if (statement.empty()) {
                continue;
            }
            replaceQueryStream << statement << ";\n";
        }
        report.setReplaceQuery(replaceQueryStream.str());

        if (_closeStandardFds) {
            close(STDIN_FILENO);
            close(STDOUT_FILENO);
            close(STDERR_FILENO);
        }

        if (!_plan.reportPath().empty()) {
            report.writeToJSON(_plan.reportPath());
        }
    }


}
