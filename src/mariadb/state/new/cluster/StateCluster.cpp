//
// Created by cheesekun on 6/20/23.
//

#include <algorithm>
#include <sstream>

#include <execution>
#include <utility>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include "../StateChangeContext.hpp"
#include "utils/StringUtil.hpp"
#include "StateCluster.hpp"

#include "ultraverse_state.pb.h"

namespace ultraverse::state::v2 {

    namespace {
        constexpr size_t kParallelMinItems = 256;

        std::set<std::string> normalizeKeyColumns(const std::set<std::string> &keyColumns) {
            std::set<std::string> normalized;
            for (const auto &keyColumn : keyColumns) {
                normalized.insert(utility::toLower(keyColumn));
            }
            return normalized;
        }

        std::vector<std::vector<std::string>> normalizeKeyColumnGroups(
            const std::set<std::string> &keyColumns,
            const std::vector<std::vector<std::string>> &keyColumnGroups) {
            std::vector<std::vector<std::string>> normalizedGroups;
            std::unordered_set<std::string> usedColumns;

            auto appendGroup = [&](const std::vector<std::string> &group) {
                std::vector<std::string> normalizedGroup;
                for (const auto &column : group) {
                    auto normalized = utility::toLower(column);
                    if (normalized.empty()) {
                        continue;
                    }
                    if (!usedColumns.insert(normalized).second) {
                        continue;
                    }
                    normalizedGroup.push_back(std::move(normalized));
                }
                if (!normalizedGroup.empty()) {
                    normalizedGroups.push_back(std::move(normalizedGroup));
                }
            };

            for (const auto &group : keyColumnGroups) {
                appendGroup(group);
            }

            for (const auto &column : keyColumns) {
                auto normalized = utility::toLower(column);
                if (normalized.empty()) {
                    continue;
                }
                if (usedColumns.insert(normalized).second) {
                    normalizedGroups.push_back({normalized});
                }
            }

            return normalizedGroups;
        }

        std::vector<bool> buildGroupCompositeFlags(const std::vector<std::vector<std::string>> &groups) {
            std::vector<bool> flags;
            flags.reserve(groups.size());

            for (const auto &group : groups) {
                if (group.size() <= 1) {
                    flags.push_back(false);
                    continue;
                }

                std::string tableName;
                bool sameTable = true;
                for (const auto &column : group) {
                    const auto pair = utility::splitTableName(column);
                    if (pair.first.empty()) {
                        sameTable = false;
                        break;
                    }
                    if (tableName.empty()) {
                        tableName = pair.first;
                    } else if (tableName != pair.first) {
                        sameTable = false;
                        break;
                    }
                }

                flags.push_back(sameTable && !tableName.empty());
            }

            return flags;
        }

        std::unordered_map<std::string, std::vector<StateCluster::GroupProjection>> buildKeyColumnGroupsByTable(
            const std::vector<std::vector<std::string>> &keyColumnGroups) {
            std::unordered_map<std::string, std::vector<StateCluster::GroupProjection>> mapping;

            for (size_t index = 0; index < keyColumnGroups.size(); index++) {
                const auto &group = keyColumnGroups[index];
                if (group.empty()) {
                    continue;
                }

                std::unordered_map<std::string, std::vector<std::string>> projections;
                for (const auto &column : group) {
                    const auto pair = utility::splitTableName(column);
                    if (pair.first.empty()) {
                        continue;
                    }
                    projections[pair.first].push_back(column);
                }

                for (auto &pair : projections) {
                    if (pair.second.empty()) {
                        continue;
                    }
                    StateCluster::GroupProjection projection;
                    projection.groupIndex = index;
                    projection.columns = std::move(pair.second);
                    mapping[pair.first].push_back(std::move(projection));
                }
            }

            return mapping;
        }

        std::string normalizeColumnName(const RelationshipResolver &resolver, const std::string &column) {
            std::string resolved = resolver.resolveChain(column);
            if (resolved.empty()) {
                resolved = column;
            }
            return utility::toLower(resolved);
        }

        bool isSinglePointRange(const StateRange &range) {
            if (range.wildcard()) {
                return false;
            }
            const auto *vec = range.GetRange();
            if (vec == nullptr || vec->size() != 1) {
                return false;
            }
            const auto &seg = (*vec)[0];
            return !seg.begin.IsNone() && !seg.end.IsNone() &&
                   seg.begin.IsEqual() && seg.end.IsEqual() &&
                   seg.begin == seg.end;
        }
    }
    
    StateCluster::Cluster::Cluster(): read(), write() {
    
    }
    
    StateCluster::Cluster::Cluster(const StateCluster::Cluster &other):
        read(other.read),
        write(other.write),
        pendingRead(other.pendingRead),
        pendingWrite(other.pendingWrite),
        pendingReadPoints(other.pendingReadPoints),
        pendingWritePoints(other.pendingWritePoints)
    {
        rebuildNonPointIndex();
    }

    void StateCluster::Cluster::rebuildNonPointIndex() {
        nonPointRead.clear();
        for (const auto &entry : read) {
            if (!isSinglePointRange(entry.first)) {
                nonPointRead.push_back(&entry);
            }
        }
        nonPointWrite.clear();
        for (const auto &entry : write) {
            if (!isSinglePointRange(entry.first)) {
                nonPointWrite.push_back(&entry);
            }
        }
    }
    
    decltype(StateCluster::Cluster::read.begin()) StateCluster::Cluster::findByRange(StateCluster::ClusterType type, const StateRange &range) {
        auto &cluster = type == READ ? read : write;
        auto &mutex = type == READ ? readLock : writeLock;
        
        std::scoped_lock _lock(mutex);
        
        return std::find_if(cluster.begin(), cluster.end(), [&range](const auto &pair) {
            return pair.first == range || StateRange::isIntersects(pair.first, range);
        });
    }
    
    decltype(StateCluster::Cluster::pendingRead.begin()) StateCluster::Cluster::pending_findByRange(StateCluster::ClusterType type, const StateRange &range) {
        auto &cluster = type == READ ? pendingRead : pendingWrite;
        return std::find_if(cluster.begin(), cluster.end(), [&range](const auto &pair) {
            return pair.first == range || StateRange::isIntersects(pair.first, range);
        });
    }
    
    void StateCluster::Cluster::merge(StateCluster::ClusterType type) {
        auto &cluster = type == READ ? pendingRead : pendingWrite;
        auto &points = type == READ ? pendingReadPoints : pendingWritePoints;
        auto &mutex = type == READ ? readLock : writeLock;
        
        std::scoped_lock _lock(mutex);
        
        std::vector<std::pair<StateRange, std::unordered_set<gid_t>>> merged;
        merged.reserve(cluster.size());
        
        for (auto &it : cluster) {
            auto &range = it.first;
            auto &gids = it.second;
            
            auto it2 = std::find_if(merged.begin(), merged.end(), [&range](const auto &pair) {
                return pair.first == range || StateRange::isIntersects(pair.first, range);
            });
            
            if (it2 == merged.end()) {
                merged.emplace_back(std::move(range), std::move(gids));
            } else {
                it2->first.OR_FAST(range);
                it2->second.insert(gids.begin(), gids.end());
            }
        }

        // If any non-point/wildcard ranges exist, fold intersecting point ranges into them.
        if (!merged.empty() && !points.empty()) {
            for (auto ptIt = points.begin(); ptIt != points.end(); ) {
                auto it2 = std::find_if(merged.begin(), merged.end(), [&ptIt](const auto &pair) {
                    return pair.first == ptIt->first || StateRange::isIntersects(pair.first, ptIt->first);
                });
                if (it2 != merged.end()) {
                    it2->first.OR_FAST(ptIt->first);
                    it2->second.insert(ptIt->second.begin(), ptIt->second.end());
                    ptIt = points.erase(ptIt);
                } else {
                    ++ptIt;
                }
            }
        }
        
        cluster = std::move(merged);
    }
    
    void StateCluster::merge() {
        for (auto &pair : _clusters) {
            auto &cluster = pair.second;
            
            _logger->info("performing merge for {}", pair.first);
            
            cluster.merge(READ);
            cluster.merge(WRITE);
            
            _logger->info("finalizing {}", pair.first);
            
            cluster.finalize();
        }
    }
    
    void StateCluster::Cluster::finalize() {
        if (read.empty() && !pendingReadPoints.empty()) {
            read = std::move(pendingReadPoints);
            pendingReadPoints.clear();
        } else {
            for (auto &pair : pendingReadPoints) {
                auto &dst = read[pair.first];
                dst.insert(pair.second.begin(), pair.second.end());
            }
            pendingReadPoints.clear();
        }
        for (auto &pair: pendingRead) {
            auto &dst = read[pair.first];
            dst.insert(pair.second.begin(), pair.second.end());
        }
        pendingRead.clear();

        if (write.empty() && !pendingWritePoints.empty()) {
            write = std::move(pendingWritePoints);
            pendingWritePoints.clear();
        } else {
            for (auto &pair : pendingWritePoints) {
                auto &dst = write[pair.first];
                dst.insert(pair.second.begin(), pair.second.end());
            }
            pendingWritePoints.clear();
        }
        for (auto &pair: pendingWrite) {
            auto &dst = write[pair.first];
            dst.insert(pair.second.begin(), pair.second.end());
        }
        pendingWrite.clear();

        rebuildNonPointIndex();
    }
    
    
    std::optional<StateRange> StateCluster::Cluster::match(StateCluster::ClusterType type,
                                                           const std::string &columnName,
                                                           const ClusterMap &cluster,
                                                           const std::vector<StateItem> &items,
                                                           const RelationshipResolver &resolver) {
        const bool useParallel = items.size() >= kParallelMinItems;
        auto it = std::find_if(cluster.begin(), cluster.end(), [type, &resolver, &columnName, &items, useParallel](const auto &pair) {
            const StateRange &range = pair.first;
            if (useParallel) {
                return std::any_of(std::execution::par, items.begin(), items.end(), [type, &resolver, &columnName, &range](const StateItem &item) {
                    // FIXME: 이거 개느릴거같은데;;
                    
                    // Q: 이거 std::move 해야 하지 않나?
                    // A: 아니야. 그냥 const & 로 해야해. 그래야 더 빠르거든.
                    // Q: 왜?
                    // A: std::move 는 rvalue 로 바꿔주는거야. 그래서 이동 생성자를 호출하거든.
                    
                    const auto &real = resolver.resolveRowChain(item);
                    
                    if (real != nullptr) {
                        return real->name == columnName && StateRange::isIntersects(real->MakeRange2(), range);
                    } else {
                        const auto &realColumn = resolver.resolveChain(item.name);
                        
                        if (!realColumn.empty()) {
                            return realColumn == columnName && StateRange::isIntersects(item.MakeRange2(), range);
                        } else {
                            return item.name == columnName && StateRange::isIntersects(item.MakeRange2(), range);
                        }
                    }
                });
            }

            return std::any_of(items.begin(), items.end(), [type, &resolver, &columnName, &range](const StateItem &item) {
                // FIXME: 이거 개느릴거같은데;;
                
                // Q: 이거 std::move 해야 하지 않나?
                // A: 아니야. 그냥 const & 로 해야해. 그래야 더 빠르거든.
                // Q: 왜?
                // A: std::move 는 rvalue 로 바꿔주는거야. 그래서 이동 생성자를 호출하거든.
                
                const auto &real = resolver.resolveRowChain(item);
                
                if (real != nullptr) {
                    return real->name == columnName && StateRange::isIntersects(real->MakeRange2(), range);
                } else {
                    const auto &realColumn = resolver.resolveChain(item.name);
                    
                    if (!realColumn.empty()) {
                        return realColumn == columnName && StateRange::isIntersects(item.MakeRange2(), range);
                    } else {
                        return item.name == columnName && StateRange::isIntersects(item.MakeRange2(), range);
                    }
                }
            });
        });
        
        if (it == cluster.end()) {
            return std::nullopt;
        }
        
        return it->first;
    }
    
    StateCluster::StateCluster(const std::set<std::string> &keyColumns,
                               const std::vector<std::vector<std::string>> &keyColumnGroups):
        _logger(createLogger("StateCluster")),
        _keyColumns(normalizeKeyColumns(keyColumns)),
        _keyColumnGroups(normalizeKeyColumnGroups(keyColumns, keyColumnGroups)),
        _groupIsComposite(buildGroupCompositeFlags(_keyColumnGroups)),
        _keyColumnGroupsByTable(buildKeyColumnGroupsByTable(_keyColumnGroups)),
        _clusters()
    {
        _keyColumns.clear();
        for (const auto &group : _keyColumnGroups) {
            for (const auto &column : group) {
                _keyColumns.insert(column);
            }
        }

        _clusters.reserve(_keyColumns.size() * 2);
        for (const auto &keyColumn : _keyColumns) {
            _clusters.emplace(keyColumn, Cluster{});
        }
    }
    
    const std::set<std::string> &StateCluster::keyColumns() const {
        return _keyColumns;
    }
    
    const std::unordered_map<std::string, StateCluster::Cluster> &StateCluster::clusters() const {
        return _clusters;
    }
    
    bool StateCluster::isKeyColumnItem(const RelationshipResolver &resolver, const StateItem &item) const {
        return std::any_of(
        _keyColumns.begin(), _keyColumns.end(),
            [&resolver, &item](const auto &keyColumn) {
                // 과연 이게 맞는가? alias + foreign key를 고려해야 하지 않을까?
                auto realColumn = resolver.resolveChain(item.name);
                
                return (item.name == keyColumn) ||
                       (!realColumn.empty() && realColumn == keyColumn);
            }
        );
    }
    
    void StateCluster::insert2(StateCluster::ClusterType type, const std::string &columnName, const StateRange &range, gid_t gid) {
        auto it = _clusters.find(columnName);
        if (it == _clusters.end()) {
            return;
        }
        auto &clusterContainer = it->second;
        auto &mutex = type == READ ? clusterContainer.readLock : clusterContainer.writeLock;
        
        std::scoped_lock _lock(mutex);

        if (isSinglePointRange(range)) {
            auto &points = type == READ ? clusterContainer.pendingReadPoints : clusterContainer.pendingWritePoints;
            points[range].emplace(gid);
            return;
        }

        auto &cluster = type == READ ? clusterContainer.pendingRead : clusterContainer.pendingWrite;
        auto it2 = clusterContainer.pending_findByRange(type, range);
        
        if (it2 != cluster.end()) {
            StateRange dstRange(it2->first);
            dstRange.OR_FAST(range);
            
            if (it2->first != dstRange) {
                it2->first = dstRange;
            }
            it2->second.emplace(gid);
        } else {
            cluster.emplace_back(std::make_pair(range, std::unordered_set<gid_t> { gid }));
        }
    }
    
    std::pair<std::vector<StateItem>, std::vector<StateItem>>
    StateCluster::extractItems(Transaction &transaction, const RelationshipResolver &resolver) const {
        
        std::map<std::string, StateItem> readKeyItems;
        std::map<std::string, StateItem> writeKeyItems;
        
        std::vector<StateItem> _readKeyItems;
        std::vector<StateItem> _writeKeyItems;
        
        auto mergeItem = [&readKeyItems, &writeKeyItems](bool isWrite, StateItem candidate) {
            auto &target = isWrite ? writeKeyItems : readKeyItems;
            std::string key = utility::toLower(candidate.name);
            candidate.name = key;

            auto it = target.find(key);
            if (it == target.end()) {
                target.emplace(key, std::move(candidate));
                return;
            }

            auto isWildcard = [](const StateItem &item) {
                return item.function_type == FUNCTION_WILDCARD;
            };

            if (isWildcard(it->second)) {
                return;
            }
            if (isWildcard(candidate)) {
                it->second = std::move(candidate);
                return;
            }

            StateItem merged;
            merged.name = key;
            merged.condition_type = EN_CONDITION_OR;
            merged.function_type = FUNCTION_NONE;

            auto appendArgs = [&merged](const StateItem &item) {
                if (item.condition_type == EN_CONDITION_OR) {
                    merged.arg_list.insert(merged.arg_list.end(), item.arg_list.begin(), item.arg_list.end());
                } else {
                    merged.arg_list.push_back(item);
                }
            };

            appendArgs(it->second);
            appendArgs(candidate);

            it->second = std::move(merged);
        };

        auto processFn = [this, &resolver, &mergeItem](bool isWrite) {
            return [this, &resolver, &mergeItem, isWrite](const StateItem &item) {
                std::string itemName = utility::toLower(item.name);
                const auto &real = resolver.resolveRowChain(item);

                if (real != nullptr) {
                    StateItem resolved = *real;
                    resolved.name = utility::toLower(real->name);
                    mergeItem(isWrite, std::move(resolved));
                } else {
                    const auto &realColumn = utility::toLower(resolver.resolveChain(item.name));

                    if (!realColumn.empty()) {
                        // real row를 해결하지 못했지만, realColumn은 해결한 경우 => 즉, foreignKey인 경우
                        StateItem resolved = item;
                        resolved.name = realColumn;
                        mergeItem(isWrite, std::move(resolved));
                    } else if (_keyColumns.find(itemName) != _keyColumns.end()) {
                        // real row도 해결하지 못하고, realColumn도 해결하지 못한 경우 => keyColumn인 경우
                        StateItem resolved = item;
                        resolved.name = itemName;
                        mergeItem(isWrite, std::move(resolved));
                    }
                }
            };
        };
        
        {
            auto it = transaction.readSet_begin();
            const auto &end = it.end();
            
            std::for_each(it, end, processFn(false));
        }
        
        {
            auto it = transaction.writeSet_begin();
            const auto &end = it.end();
            
            std::for_each(it, end, processFn(true));
        }
        
        
        for (size_t groupIndex = 0; groupIndex < _keyColumnGroups.size(); groupIndex++) {
            if (groupIndex >= _groupIsComposite.size() || !_groupIsComposite[groupIndex]) {
                continue;
            }
            const auto &group = _keyColumnGroups[groupIndex];
            if (group.empty()) {
                continue;
            }

            {
                std::set<std::string> foundReadColumns;
                for (const auto &keyColumn : group) {
                    if (readKeyItems.find(keyColumn) != readKeyItems.end()) {
                        foundReadColumns.insert(keyColumn);
                    }
                }

                if (!foundReadColumns.empty() && foundReadColumns.size() != group.size()) {
                    for (const auto &keyColumn : group) {
                        if (foundReadColumns.find(keyColumn) != foundReadColumns.end()) {
                            continue;
                        }
                        readKeyItems[keyColumn] = StateItem::Wildcard(keyColumn);
                    }
                }
            }

            {
                std::set<std::string> foundWriteColumns;
                for (const auto &keyColumn : group) {
                    if (writeKeyItems.find(keyColumn) != writeKeyItems.end()) {
                        foundWriteColumns.insert(keyColumn);
                    }
                }

                if (!foundWriteColumns.empty() && foundWriteColumns.size() != group.size()) {
                    for (const auto &keyColumn : group) {
                        if (foundWriteColumns.find(keyColumn) != foundWriteColumns.end()) {
                            continue;
                        }
                        writeKeyItems[keyColumn] = StateItem::Wildcard(keyColumn);
                    }
                }
            }
        }
        
        // insert all values to vector
        _readKeyItems.reserve(readKeyItems.size());
        std::transform(
            readKeyItems.begin(), readKeyItems.end(),
            std::back_inserter(_readKeyItems),
            [](const auto &pair) {
                return pair.second;
            }
        );
        
        _writeKeyItems.reserve(writeKeyItems.size());
        std::transform(
            writeKeyItems.begin(), writeKeyItems.end(),
            std::back_inserter(_writeKeyItems),
            [](const auto &pair) {
                return pair.second;
            }
        );
        
        return std::make_pair(
            std::move(_readKeyItems),
            std::move(_writeKeyItems)
        );
    }
    
    
    void StateCluster::insert(StateCluster::ClusterType type, const std::vector<StateItem> &items, gid_t gid) {
        std::for_each(items.begin(), items.end(), [this, type, gid](const auto &item) {
            insert2(type, item.name, item.MakeRange2(), gid);
        });
    }
    
    void StateCluster::insert(const std::shared_ptr<Transaction>& transaction, const RelationshipResolver &resolver) {
        const auto &rwItemsPair = extractItems(*transaction, resolver);
        
        insert(READ, rwItemsPair.first, transaction->gid());
        insert(WRITE, rwItemsPair.second, transaction->gid());
    }
    
    std::optional<StateRange> StateCluster::match(StateCluster::ClusterType type, const std::string &columnName,
                                                  const std::shared_ptr<Transaction> &transaction,
                                                  const RelationshipResolver &resolver) const {
        
        if (_clusters.find(columnName) == _clusters.end()) {
            return std::nullopt;
        }
        
        const auto &cluster = _clusters.at(columnName);
        const auto &rwItemsPair = extractItems(*transaction, resolver);
        
        if (type == READ) {
            return std::move(StateCluster::Cluster::match(READ, columnName, cluster.read, rwItemsPair.first, resolver));
        }
        
        if (type == WRITE) {
            return std::move(StateCluster::Cluster::match(WRITE, columnName, cluster.write, rwItemsPair.second, resolver));
        }
        
        return std::nullopt;
    }
    
    void StateCluster::describe() {
        std::cerr << "StateCluster::describe()" << std::endl;
        
        for (const auto &pair : _clusters) {
            std::cerr << "[" << pair.first << "]" << std::endl;
            std::cerr << "  READ" << std::endl;
            for (const auto &pair2 : pair.second.read) {
                std::cerr << "    " << pair2.first.MakeWhereQuery(pair.first) << " => ";
                for (const auto &gid : pair2.second) {
                    std::cerr << gid << ", ";
                }
                std::cerr << std::endl;
            }
            
            std::cerr << "  WRITE" << std::endl;
            for (const auto &pair2 : pair.second.read) {
                std::cerr << "    " << pair2.first.MakeWhereQuery(pair.first) << " => ";
                for (const auto &gid : pair2.second) {
                    std::cerr << gid << ", ";
                }
                std::cerr << std::endl;
            }
            std::cerr << std::endl;
        }
    }
    
    void StateCluster::addRollbackTarget(const std::shared_ptr<Transaction> &transaction,
                                         const RelationshipResolver &resolver,
                                         bool revalidate) {
        std::unique_lock<std::shared_mutex> lock(_targetCacheLock);
        
        _rollbackTargets.insert(std::make_pair(transaction->gid(), TargetTransactionCache {
            transaction,
            {}, {}
        }));
        
        if (revalidate) {
            invalidateTargetCache(resolver);
        }
    }
    
    void StateCluster::addPrependTarget(gid_t gid,
                                        const std::shared_ptr<Transaction> &transaction,
                                        const RelationshipResolver &resolver) {
        std::unique_lock<std::shared_mutex> lock(_targetCacheLock);
        
        _prependTargets.insert(std::make_pair(gid, TargetTransactionCache {
            transaction,
            {}, {}
        }));
        
        invalidateTargetCache(resolver);
    }

    std::unordered_map<std::string, std::vector<StateRange>> StateCluster::extractMutatedKeyRanges(
        Transaction &transaction,
        const RelationshipResolver &resolver
    ) const {
        std::unordered_map<std::string, std::vector<StateRange>> rangesByColumn;
        std::unordered_set<std::string> writtenTables;

        for (const auto &query : transaction.queries()) {
            if (query == nullptr) {
                continue;
            }
            for (const auto &col : query->writeColumns()) {
                const auto tablePair = utility::splitTableName(utility::toLower(col));
                if (!tablePair.first.empty()) {
                    writtenTables.insert(tablePair.first);
                }
            }
        }
        for (auto it = transaction.writeSet_begin(); it != transaction.writeSet_end(); ++it) {
            const auto &item = *it;
            const auto tablePair = utility::splitTableName(utility::toLower(item.name));
            if (!tablePair.first.empty()) {
                writtenTables.insert(tablePair.first);
            }
        }

        auto addRange = [&](const std::string &rawColumn, const StateRange &range) {
            std::string column = normalizeColumnName(resolver, rawColumn);
            if (column.empty()) {
                column = utility::toLower(rawColumn);
            }
            if (_clusters.find(column) == _clusters.end()) {
                return;
            }
            auto &vec = rangesByColumn[column];
            if (std::find(vec.begin(), vec.end(), range) == vec.end()) {
                vec.push_back(range);
            }
        };

        const auto rwItemsPair = extractItems(transaction, resolver);
        for (const auto &item : rwItemsPair.second) {
            addRange(item.name, item.MakeRange2());
        }

        // For UPDATE/DELETE statements, identifying key columns often appear only in WHERE (readSet)
        // on a table that the transaction writes to.
        if (!writtenTables.empty()) {
            for (auto it = transaction.readSet_begin(); it != transaction.readSet_end(); ++it) {
                const auto &item = *it;
                const auto lowered = utility::toLower(item.name);
                const auto tablePair = utility::splitTableName(lowered);
                if (tablePair.first.empty() || writtenTables.find(tablePair.first) == writtenTables.end()) {
                    continue;
                }

                const auto real = resolver.resolveRowChain(item);
                if (real != nullptr) {
                    addRange(real->name, real->MakeRange2());
                } else {
                    const auto realColumn = utility::toLower(resolver.resolveChain(item.name));
                    if (!realColumn.empty()) {
                        addRange(realColumn, item.MakeRange2());
                    } else if (_keyColumns.find(lowered) != _keyColumns.end()) {
                        addRange(lowered, item.MakeRange2());
                    }
                }
            }
        }

        return rangesByColumn;
    }

    std::unordered_map<std::string, std::vector<StateRange>> StateCluster::extractReadKeyRanges(
        Transaction &transaction,
        const RelationshipResolver &resolver
    ) const {
        std::unordered_map<std::string, std::vector<StateRange>> readRangesByColumn;
        const auto rwItemsPair = extractItems(transaction, resolver);
        if (rwItemsPair.first.empty()) {
            return readRangesByColumn;
        }

        for (const auto &item : rwItemsPair.first) {
            std::string column = normalizeColumnName(resolver, item.name);
            if (column.empty()) {
                column = utility::toLower(item.name);
            }
            if (_clusters.find(column) == _clusters.end()) {
                continue;
            }
            auto range = item.MakeRange2();
            auto &vec = readRangesByColumn[column];
            if (std::find(vec.begin(), vec.end(), range) == vec.end()) {
                vec.push_back(std::move(range));
            }
        }
        return readRangesByColumn;
    }

    bool StateCluster::addPropagatedTarget(const std::shared_ptr<Transaction> &transaction,
                                           const RelationshipResolver &resolver) {
        if (transaction == nullptr) {
            return false;
        }

        const auto mutatedRanges = extractMutatedKeyRanges(*transaction, resolver);
        if (mutatedRanges.empty()) {
            return false;
        }

        std::unique_lock<std::shared_mutex> lock(_targetCacheLock);
        if (_resolvedKeyColumnGroups.empty()) {
            rebuildResolvedKeyColumnGroups(resolver);
        }

        bool added = false;
        for (const auto &pair : mutatedRanges) {
            const auto &column = pair.first;
            for (const auto &range : pair.second) {
                if (_propagatedWriteRanges[column].insert(range).second) {
                    indexTargetRangeLocked(column, range);
                    added = true;
                }
            }
        }

        return added;
    }

    bool StateCluster::addPropagatedTargetRanges(
        const std::vector<std::string> &keyColumnDict,
        const std::vector<std::pair<uint32_t, StateRange>> &mutatedRanges,
        const RelationshipResolver &resolver
    ) {
        if (mutatedRanges.empty()) {
            return false;
        }

        std::unique_lock<std::shared_mutex> lock(_targetCacheLock);
        if (_resolvedKeyColumnGroups.empty()) {
            rebuildResolvedKeyColumnGroups(resolver);
        }

        bool added = false;
        for (const auto &entry : mutatedRanges) {
            if (entry.first >= keyColumnDict.size()) {
                continue;
            }
            const auto &column = keyColumnDict[entry.first];
            if (_clusters.find(column) == _clusters.end()) {
                continue;
            }
            if (_propagatedWriteRanges[column].insert(entry.second).second) {
                indexTargetRangeLocked(column, entry.second);
                added = true;
            }
        }

        return added;
    }

    bool StateCluster::addPropagatedTargetRange(
        const std::string &column,
        const StateRange &range,
        const RelationshipResolver &resolver
    ) {
        if (_clusters.find(column) == _clusters.end()) {
            return false;
        }

        std::unique_lock<std::shared_mutex> lock(_targetCacheLock);
        if (_resolvedKeyColumnGroups.empty()) {
            rebuildResolvedKeyColumnGroups(resolver);
        }

        if (_propagatedWriteRanges[column].insert(range).second) {
            indexTargetRangeLocked(column, range);
            return true;
        }
        return false;
    }

    std::vector<gid_t> StateCluster::getWritersForRange(
        const std::string &column,
        const StateRange &range,
        gid_t minGidInclusive
    ) const {
        std::vector<gid_t> result;
        auto clusterIt = _clusters.find(column);
        if (clusterIt == _clusters.end()) {
            return result;
        }
        const auto &cluster = clusterIt->second;

        if (isSinglePointRange(range)) {
            auto exactIt = cluster.write.find(range);
            if (exactIt != cluster.write.end()) {
                result.reserve(exactIt->second.size());
                for (gid_t g : exactIt->second) {
                    if (g >= minGidInclusive) {
                        result.push_back(g);
                    }
                }
            }
            if (!cluster.nonPointWrite.empty()) {
                std::unordered_set<gid_t> seen(result.begin(), result.end());
                for (const auto *entryPtr : cluster.nonPointWrite) {
                    if (entryPtr->first == range || StateRange::isIntersects(entryPtr->first, range)) {
                        for (gid_t g : entryPtr->second) {
                            if (g >= minGidInclusive && seen.insert(g).second) {
                                result.push_back(g);
                            }
                        }
                    }
                }
            }
        } else {
            std::unordered_set<gid_t> seen;
            for (const auto &entry : cluster.write) {
                if (entry.first == range || StateRange::isIntersects(entry.first, range)) {
                    for (gid_t g : entry.second) {
                        if (g >= minGidInclusive && seen.insert(g).second) {
                            result.push_back(g);
                        }
                    }
                }
            }
        }

        std::sort(result.begin(), result.end());
        return result;
    }

    std::vector<gid_t> StateCluster::collectPrerequisiteWriters(
        const std::shared_ptr<Transaction> &transaction,
        gid_t minGidInclusive,
        gid_t maxGidExclusive,
        const RelationshipResolver &resolver
    ) const {
        if (transaction == nullptr || minGidInclusive >= maxGidExclusive) {
            return {};
        }

        const auto readRangesByColumn = extractReadKeyRanges(*transaction, resolver);
        if (readRangesByColumn.empty()) {
            return {};
        }

        std::vector<std::string> dict;
        std::vector<std::pair<uint32_t, StateRange>> flat;
        dict.reserve(readRangesByColumn.size());
        for (const auto &pair : readRangesByColumn) {
            const auto colId = static_cast<uint32_t>(dict.size());
            dict.push_back(pair.first);
            for (const auto &range : pair.second) {
                flat.emplace_back(colId, range);
            }
        }
        return collectPrerequisiteWritersFromRanges(dict, flat, minGidInclusive, maxGidExclusive);
    }

    std::vector<gid_t> StateCluster::collectPrerequisiteWritersFromRanges(
        const std::vector<std::string> &keyColumnDict,
        const std::vector<std::pair<uint32_t, StateRange>> &readRanges,
        gid_t minGidInclusive,
        gid_t maxGidExclusive
    ) const {
        std::vector<gid_t> result;
        if (readRanges.empty() || minGidInclusive >= maxGidExclusive) {
            return result;
        }

        std::unordered_map<std::string, std::vector<StateRange>> readRangesByColumn;
        for (const auto &entry : readRanges) {
            if (entry.first >= keyColumnDict.size()) {
                continue;
            }
            const auto &column = keyColumnDict[entry.first];
            if (_clusters.find(column) == _clusters.end()) {
                continue;
            }
            readRangesByColumn[column].push_back(entry.second);
        }

        if (readRangesByColumn.empty()) {
            return result;
        }

        const auto &groups = _resolvedKeyColumnGroups.empty() ? _keyColumnGroups : _resolvedKeyColumnGroups;
        const auto &groupIsComposite = _resolvedKeyColumnGroups.empty() ? _groupIsComposite : _resolvedGroupIsComposite;

        std::unordered_set<gid_t> collected;

        auto collectWritersForColumn = [&](const std::string &column,
                                           const std::vector<StateRange> &ranges,
                                           std::unordered_set<gid_t> &out) {
            auto clusterIt = _clusters.find(column);
            if (clusterIt == _clusters.end()) {
                return;
            }
            const auto &cluster = clusterIt->second;
            for (const auto &range : ranges) {
                if (isSinglePointRange(range)) {
                    auto exactIt = cluster.write.find(range);
                    if (exactIt != cluster.write.end()) {
                        for (gid_t g : exactIt->second) {
                            if (g >= minGidInclusive && g < maxGidExclusive) {
                                out.insert(g);
                            }
                        }
                    }
                    for (const auto *entryPtr : cluster.nonPointWrite) {
                        if (entryPtr->first == range || StateRange::isIntersects(entryPtr->first, range)) {
                            for (gid_t g : entryPtr->second) {
                                if (g >= minGidInclusive && g < maxGidExclusive) {
                                    out.insert(g);
                                }
                            }
                        }
                    }
                } else {
                    for (const auto &entry : cluster.write) {
                        if (entry.first == range || StateRange::isIntersects(entry.first, range)) {
                            for (gid_t g : entry.second) {
                                if (g >= minGidInclusive && g < maxGidExclusive) {
                                    out.insert(g);
                                }
                            }
                        }
                    }
                }
            }
        };

        for (size_t groupIndex = 0; groupIndex < groups.size(); groupIndex++) {
            const auto &group = groups[groupIndex];
            if (group.empty()) {
                continue;
            }

            const bool isComposite =
                groupIndex < groupIsComposite.size() && groupIsComposite[groupIndex];

            if (isComposite) {
                bool allPresent = true;
                for (const auto &col : group) {
                    if (readRangesByColumn.find(col) == readRangesByColumn.end()) {
                        allPresent = false;
                        break;
                    }
                }
                if (!allPresent) {
                    continue;
                }

                std::unordered_set<gid_t> intersection;
                bool first = true;
                for (const auto &col : group) {
                    std::unordered_set<gid_t> colWriters;
                    collectWritersForColumn(col, readRangesByColumn.at(col), colWriters);
                    if (first) {
                        intersection = std::move(colWriters);
                        first = false;
                    } else {
                        std::unordered_set<gid_t> next;
                        for (gid_t g : intersection) {
                            if (colWriters.find(g) != colWriters.end()) {
                                next.insert(g);
                            }
                        }
                        intersection = std::move(next);
                    }
                    if (intersection.empty()) {
                        break;
                    }
                }
                collected.insert(intersection.begin(), intersection.end());
            } else {
                for (const auto &col : group) {
                    auto it = readRangesByColumn.find(col);
                    if (it == readRangesByColumn.end()) {
                        continue;
                    }
                    collectWritersForColumn(col, it->second, collected);
                }
            }
        }

        result.assign(collected.begin(), collected.end());
        std::sort(result.begin(), result.end());
        return result;
    }

    void StateCluster::normalizeWithResolver(const RelationshipResolver &resolver) {
        std::vector<std::vector<std::string>> normalizedGroups;
        normalizedGroups.reserve(_keyColumnGroups.size());
        std::unordered_set<std::string> usedColumns;

        for (const auto &group : _keyColumnGroups) {
            if (group.empty()) {
                continue;
            }

            std::vector<std::string> normalizedGroup;
            normalizedGroup.reserve(group.size());
            for (const auto &column : group) {
                auto normalized = normalizeColumnName(resolver, column);
                if (normalized.empty()) {
                    continue;
                }
                if (!usedColumns.insert(normalized).second) {
                    continue;
                }
                normalizedGroup.push_back(std::move(normalized));
            }

            if (!normalizedGroup.empty()) {
                normalizedGroups.push_back(std::move(normalizedGroup));
            }
        }

        _keyColumnGroups = std::move(normalizedGroups);
        _groupIsComposite = buildGroupCompositeFlags(_keyColumnGroups);
        _keyColumnGroupsByTable = buildKeyColumnGroupsByTable(_keyColumnGroups);

        _keyColumns.clear();
        for (const auto &group : _keyColumnGroups) {
            for (const auto &column : group) {
                _keyColumns.insert(column);
            }
        }

        // Fast path: if all loaded cluster keys are already canonical and have no pending entries
        // (always true when loading a previously normalized .ultcluster file), avoid copying & re-merging
        // tens of thousands of StateRange entries.
        bool alreadyNormalized = true;
        for (const auto &pair : _clusters) {
            auto normalized = normalizeColumnName(resolver, pair.first);
            if (normalized != pair.first ||
                !pair.second.pendingRead.empty() ||
                !pair.second.pendingWrite.empty() ||
                !pair.second.pendingReadPoints.empty() ||
                !pair.second.pendingWritePoints.empty()) {
                alreadyNormalized = false;
                break;
            }
        }
        if (alreadyNormalized) {
            for (const auto &keyColumn : _keyColumns) {
                if (_clusters.find(keyColumn) == _clusters.end()) {
                    _clusters.emplace(keyColumn, Cluster{});
                }
            }
            _resolvedKeyColumnGroups = _keyColumnGroups;
            _resolvedGroupIsComposite = _groupIsComposite;
            return;
        }

        std::unordered_map<std::string, Cluster> normalizedClusters;
        normalizedClusters.reserve(std::max(_clusters.size(), _keyColumns.size()));

        auto appendCluster = [&normalizedClusters](const std::string &key, const Cluster &cluster) {
            auto &target = normalizedClusters[key];
            auto addEntry = [](Cluster::PendingClusterMap &pendingVec,
                               Cluster::ClusterMap &pendingPts,
                               const StateRange &r,
                               const std::unordered_set<gid_t> &gids) {
                if (isSinglePointRange(r)) {
                    auto &dst = pendingPts[r];
                    dst.insert(gids.begin(), gids.end());
                } else {
                    pendingVec.emplace_back(r, gids);
                }
            };
            for (const auto &pair : cluster.read) {
                addEntry(target.pendingRead, target.pendingReadPoints, pair.first, pair.second);
            }
            for (const auto &pair : cluster.write) {
                addEntry(target.pendingWrite, target.pendingWritePoints, pair.first, pair.second);
            }
            for (const auto &pair : cluster.pendingRead) {
                addEntry(target.pendingRead, target.pendingReadPoints, pair.first, pair.second);
            }
            for (const auto &pair : cluster.pendingWrite) {
                addEntry(target.pendingWrite, target.pendingWritePoints, pair.first, pair.second);
            }
            for (const auto &pair : cluster.pendingReadPoints) {
                auto &dst = target.pendingReadPoints[pair.first];
                dst.insert(pair.second.begin(), pair.second.end());
            }
            for (const auto &pair : cluster.pendingWritePoints) {
                auto &dst = target.pendingWritePoints[pair.first];
                dst.insert(pair.second.begin(), pair.second.end());
            }
        };

        for (const auto &pair : _clusters) {
            auto normalized = normalizeColumnName(resolver, pair.first);
            if (normalized.empty()) {
                continue;
            }
            appendCluster(normalized, pair.second);
        }

        for (auto &pair : normalizedClusters) {
            pair.second.merge(READ);
            pair.second.merge(WRITE);
            pair.second.finalize();
        }

        for (const auto &keyColumn : _keyColumns) {
            if (normalizedClusters.find(keyColumn) == normalizedClusters.end()) {
                normalizedClusters.emplace(keyColumn, Cluster{});
            }
        }

        _clusters = std::move(normalizedClusters);
        _resolvedKeyColumnGroups = _keyColumnGroups;
        _resolvedGroupIsComposite = _groupIsComposite;
    }

    void StateCluster::rebuildResolvedKeyColumnGroups(const RelationshipResolver &resolver) {
        (void)resolver;
        _resolvedKeyColumnGroups = _keyColumnGroups;
        _resolvedGroupIsComposite = _groupIsComposite;
    }

    void StateCluster::indexTargetRangeLocked(const std::string &column,
                                              const StateRange &range,
                                              std::optional<StateRange> *matchedReadRange,
                                              std::optional<StateRange> *matchedWriteRange) {
        auto clusterIt = _clusters.find(column);
        if (clusterIt == _clusters.end()) {
            return;
        }
        const auto &cluster = clusterIt->second;

        std::unordered_map<StateRange, TargetGidSetRef> &cacheMap = _targetCache[column];
        TargetGidSetRef &entry = cacheMap[range];

        const bool isPoint = isSinglePointRange(range);

        auto &gidIndexSet = _targetGidIndex[column];

        if (entry.reads.empty()) {
            if (isPoint) {
                auto exactIt = cluster.read.find(range);
                if (exactIt != cluster.read.end()) {
                    entry.reads.push_back(&exactIt->second);
                    gidIndexSet.insert(exactIt->second.begin(), exactIt->second.end());
                    if (matchedReadRange != nullptr && !matchedReadRange->has_value()) {
                        *matchedReadRange = exactIt->first;
                    }
                }
                for (const auto *pairPtr : cluster.nonPointRead) {
                    if (pairPtr->first == range || StateRange::isIntersects(pairPtr->first, range)) {
                        entry.reads.push_back(&pairPtr->second);
                        gidIndexSet.insert(pairPtr->second.begin(), pairPtr->second.end());
                        if (matchedReadRange != nullptr && !matchedReadRange->has_value()) {
                            *matchedReadRange = pairPtr->first;
                        }
                    }
                }
            } else {
                for (const auto &pair : cluster.read) {
                    if (pair.first == range || StateRange::isIntersects(pair.first, range)) {
                        entry.reads.push_back(&pair.second);
                        gidIndexSet.insert(pair.second.begin(), pair.second.end());
                        if (matchedReadRange != nullptr && !matchedReadRange->has_value()) {
                            *matchedReadRange = pair.first;
                        }
                    }
                }
            }
        }

        if (entry.writes.empty()) {
            if (isPoint) {
                auto exactIt = cluster.write.find(range);
                if (exactIt != cluster.write.end()) {
                    entry.writes.push_back(&exactIt->second);
                    gidIndexSet.insert(exactIt->second.begin(), exactIt->second.end());
                    if (matchedWriteRange != nullptr && !matchedWriteRange->has_value()) {
                        *matchedWriteRange = exactIt->first;
                    }
                }
                for (const auto *pairPtr : cluster.nonPointWrite) {
                    if (pairPtr->first == range || StateRange::isIntersects(pairPtr->first, range)) {
                        entry.writes.push_back(&pairPtr->second);
                        gidIndexSet.insert(pairPtr->second.begin(), pairPtr->second.end());
                        if (matchedWriteRange != nullptr && !matchedWriteRange->has_value()) {
                            *matchedWriteRange = pairPtr->first;
                        }
                    }
                }
            } else {
                for (const auto &pair : cluster.write) {
                    if (pair.first == range || StateRange::isIntersects(pair.first, range)) {
                        entry.writes.push_back(&pair.second);
                        gidIndexSet.insert(pair.second.begin(), pair.second.end());
                        if (matchedWriteRange != nullptr && !matchedWriteRange->has_value()) {
                            *matchedWriteRange = pair.first;
                        }
                    }
                }
            }
        }
    }

    void StateCluster::invalidateTargetCache(const RelationshipResolver &resolver) {
        _targetCache.clear();
        _targetGidIndex.clear();
        rebuildResolvedKeyColumnGroups(resolver);

        auto rebuildTargets = [&](auto &targets) {
            for (auto &pair: targets) {
                auto &cache = pair.second;
                cache.read.clear();
                cache.write.clear();

                const auto fallbackMutated = cache.transaction != nullptr
                    ? extractMutatedKeyRanges(*cache.transaction, resolver)
                    : std::unordered_map<std::string, std::vector<StateRange>>{};

                for (const auto &keyColumn: _keyColumns) {
                    std::string column = resolver.resolveChain(keyColumn);

                    if (column.empty()) {
                        column = keyColumn;
                    }
                    column = utility::toLower(column);

                    auto writeRange = match(WRITE, column, cache.transaction, resolver);

                    if (writeRange.has_value()) {
                        const auto &range = writeRange.value();
                        cache.write[column] = range;

                        std::optional<StateRange> matchedRead;
                        std::optional<StateRange> matchedWrite;
                        indexTargetRangeLocked(column, range, &matchedRead, &matchedWrite);

                        if (matchedRead.has_value()) {
                            cache.read[column] = *matchedRead;
                        }
                        if (matchedWrite.has_value()) {
                            cache.write[column] = *matchedWrite;
                        }
                    } else {
                        auto fbIt = fallbackMutated.find(column);
                        if (fbIt != fallbackMutated.end() && !fbIt->second.empty()) {
                            StateRange mergedRange = fbIt->second.front();
                            for (size_t idx = 1; idx < fbIt->second.size(); idx++) {
                                mergedRange.OR_FAST(fbIt->second[idx]);
                            }
                            cache.write[column] = mergedRange;

                            std::optional<StateRange> matchedRead;
                            std::optional<StateRange> matchedWrite;
                            for (const auto &r : fbIt->second) {
                                indexTargetRangeLocked(column, r, &matchedRead, &matchedWrite);
                            }
                            if (matchedRead.has_value()) {
                                cache.read[column] = *matchedRead;
                            }
                            if (matchedWrite.has_value()) {
                                cache.write[column] = *matchedWrite;
                            }
                        }
                    }
                }
            }
        };

        rebuildTargets(_rollbackTargets);
        rebuildTargets(_prependTargets);

        for (const auto &pair : _propagatedWriteRanges) {
            for (const auto &range : pair.second) {
                indexTargetRangeLocked(pair.first, range);
            }
        }
    }

    void StateCluster::refreshTargetCache(const RelationshipResolver &resolver) {
        std::unique_lock<std::shared_mutex> lock(_targetCacheLock);
        invalidateTargetCache(resolver);
    }
    
    bool StateCluster::shouldReplay(gid_t gid) {
        std::shared_lock<std::shared_mutex> lock(_targetCacheLock);
        if (_rollbackTargets.find(gid) != _rollbackTargets.end()) {
            // 롤백 타겟 자신은 재실행되어선 안된다
            return false;
        }
        size_t matched = 0;

        const auto &groups = _resolvedKeyColumnGroups.empty() ? _keyColumnGroups : _resolvedKeyColumnGroups;
        const auto &groupIsComposite = _resolvedKeyColumnGroups.empty() ? _groupIsComposite : _resolvedGroupIsComposite;
        
        for (size_t groupIndex = 0; groupIndex < groups.size(); groupIndex++) {
            const auto &group = groups[groupIndex];
            if (group.empty()) {
                continue;
            }

            size_t count = 0;

            for (const auto &keyColumn : group) {
                auto idxIt = _targetGidIndex.find(keyColumn);
                if (idxIt == _targetGidIndex.end()) {
                    continue;
                }
                if (idxIt->second.find(gid) != idxIt->second.end()) {
                    count++;
                }
            }

            if (groupIndex < groupIsComposite.size() && groupIsComposite[groupIndex]) {
                if (count == 0) {
                    continue;
                } else if (count == group.size()) {
                    matched++;
                } else if (!_transitiveMode) {
                    return false;
                }
                continue;
            }

            if (count > 0) {
                matched++;
            }
        }
        
        return matched > 0;
    }
    
std::vector<std::string> StateCluster::generateReplaceQuery(
        const std::string &targetDB,
        const std::string &intermediateDB,
        const RelationshipResolver &resolver,
        const std::vector<ForeignKey> &foreignKeys,
        const std::vector<std::pair<std::string, std::string>> &columnAliases) {
        std::vector<std::string> queries;
        queries.emplace_back(fmt::format("USE {}", targetDB));
        queries.emplace_back("SET FOREIGN_KEY_CHECKS=0");

        auto tableProjections = _keyColumnGroupsByTable;

        std::unordered_map<std::string, size_t> keyColumnGroupIndex;
        keyColumnGroupIndex.reserve(_keyColumns.size());
        for (size_t groupIndex = 0; groupIndex < _keyColumnGroups.size(); groupIndex++) {
            const auto &group = _keyColumnGroups[groupIndex];
            for (const auto &column : group) {
                const auto normalized = utility::toLower(column);
                if (!normalized.empty()) {
                    keyColumnGroupIndex.emplace(normalized, groupIndex);
                }
            }
        }

        std::unordered_map<std::string, size_t> resolvedKeyColumnGroupIndex = keyColumnGroupIndex;
        for (const auto &pair : keyColumnGroupIndex) {
            auto resolved = utility::toLower(resolver.resolveChain(pair.first));
            if (!resolved.empty()) {
                resolvedKeyColumnGroupIndex.emplace(std::move(resolved), pair.second);
            }
        }

        auto addProjectionColumn = [&tableProjections](const std::string &tableName,
                                                       size_t groupIndex,
                                                       const std::string &columnName) {
            if (tableName.empty() || columnName.empty()) {
                return;
            }

            auto &projections = tableProjections[tableName];
            auto it = std::find_if(
                projections.begin(), projections.end(),
                [groupIndex](const GroupProjection &projection) {
                    return projection.groupIndex == groupIndex;
                }
            );

            if (it == projections.end()) {
                GroupProjection projection;
                projection.groupIndex = groupIndex;
                projection.columns.push_back(columnName);
                projections.push_back(std::move(projection));
                return;
            }

            if (std::find(it->columns.begin(), it->columns.end(), columnName) == it->columns.end()) {
                it->columns.push_back(columnName);
            }
        };

        if (!foreignKeys.empty()) {
            for (const auto &foreignKey : foreignKeys) {
                if (!foreignKey.fromTable || !foreignKey.toTable) {
                    continue;
                }

                const auto fromTable = utility::toLower(foreignKey.fromTable->getCurrentName());
                const auto toTable = utility::toLower(foreignKey.toTable->getCurrentName());
                const auto fromColumn = utility::toLower(foreignKey.fromColumn);
                const auto toColumn = utility::toLower(foreignKey.toColumn);

                if (fromTable.empty() || toTable.empty() || fromColumn.empty() || toColumn.empty()) {
                    continue;
                }

                const std::string fromExpr = fromTable + "." + fromColumn;
                const std::string toExpr = toTable + "." + toColumn;

                auto resolvedTo = utility::toLower(resolver.resolveChain(toExpr));
                if (resolvedTo.empty()) {
                    resolvedTo = toExpr;
                }

                auto it = resolvedKeyColumnGroupIndex.find(resolvedTo);
                if (it == resolvedKeyColumnGroupIndex.end()) {
                    continue;
                }

                addProjectionColumn(fromTable, it->second, fromExpr);
            }
        }

        if (!columnAliases.empty()) {
            for (const auto &aliasPair : columnAliases) {
                const auto fromExpr = utility::toLower(aliasPair.first);
                const auto toExpr = utility::toLower(aliasPair.second);
                const auto fromParts = utility::splitTableName(fromExpr);
                if (fromParts.first.empty() || fromParts.second.empty() || toExpr.empty()) {
                    continue;
                }

                auto resolvedTo = utility::toLower(resolver.resolveChain(toExpr));
                if (resolvedTo.empty()) {
                    resolvedTo = toExpr;
                }

                auto it = resolvedKeyColumnGroupIndex.find(resolvedTo);
                if (it == resolvedKeyColumnGroupIndex.end()) {
                    continue;
                }

                addProjectionColumn(fromParts.first, it->second, fromExpr);
            }
        }

        for (const auto &pair : tableProjections) {
            const auto &tableName = pair.first;
            const auto &projections = pair.second;

            bool changed = false;
            bool isWildcard = false;
            std::vector<std::string> whereGroups;

            for (const auto &projection : projections) {
                if (projection.groupIndex >= _keyColumnGroups.size()) {
                    continue;
                }
                if (projection.columns.empty()) {
                    continue;
                }

                bool groupWildcard = false;
                std::vector<std::string> whereColumns;

                for (const auto &keyColumn : projection.columns) {
                    std::string resolvedColumn = resolver.resolveChain(keyColumn);
                    std::vector<std::string> eqValues;
                    std::unordered_set<std::string> seenEqValues;
                    std::vector<std::string> conds;
                    std::unordered_set<std::string> seenConds;

                    if (resolvedColumn.empty()) {
                        resolvedColumn = keyColumn;
                    }

                    const std::string eqPrefix = keyColumn + "=";

                    auto appendRange = [&](const StateRange &range) {
                        if (range.wildcard()) {
                            groupWildcard = true;
                            return;
                        }
                        changed = true;
                        auto rawExpr = range.MakeWhereQuery(keyColumn);
                        if (rawExpr.empty()) {
                            return;
                        }

                        // Compact simple equality atoms (`col=val` or `col=v1 OR col=v2`) into `col IN (...)`
                        // to avoid multi-megabyte OR chains in MySQL.
                        bool pureEquality =
                            rawExpr.find(" AND ") == std::string::npos &&
                            rawExpr.find('<') == std::string::npos &&
                            rawExpr.find('>') == std::string::npos &&
                            rawExpr.find('(') == std::string::npos &&
                            rawExpr.find("!=") == std::string::npos;

                        std::vector<std::string> parsedAtoms;
                        if (pureEquality) {
                            size_t pos = 0;
                            const std::string sep = " OR ";
                            while (pos <= rawExpr.size()) {
                                size_t next = rawExpr.find(sep, pos);
                                std::string token = (next == std::string::npos)
                                    ? rawExpr.substr(pos)
                                    : rawExpr.substr(pos, next - pos);
                                if (token.size() > eqPrefix.size() &&
                                    token.compare(0, eqPrefix.size(), eqPrefix) == 0) {
                                    parsedAtoms.push_back(token.substr(eqPrefix.size()));
                                } else {
                                    pureEquality = false;
                                    break;
                                }
                                if (next == std::string::npos) {
                                    break;
                                }
                                pos = next + sep.size();
                            }
                        }

                        if (pureEquality && !parsedAtoms.empty()) {
                            for (auto &val : parsedAtoms) {
                                if (seenEqValues.insert(val).second) {
                                    eqValues.push_back(std::move(val));
                                }
                            }
                        } else {
                            auto expr = fmt::format("({})", rawExpr);
                            if (seenConds.insert(expr).second) {
                                conds.push_back(std::move(expr));
                            }
                        }
                    };

                    auto appendTargets = [&](const auto &targets) {
                        for (const auto &targetPair : targets) {
                            const auto &targetCache = targetPair.second;

                            auto itRead = targetCache.read.find(resolvedColumn);
                            if (itRead != targetCache.read.end()) {
                                appendRange(itRead->second);
                                if (groupWildcard) {
                                    return;
                                }
                            }

                            auto itWrite = targetCache.write.find(resolvedColumn);
                            if (itWrite != targetCache.write.end()) {
                                appendRange(itWrite->second);
                                if (groupWildcard) {
                                    return;
                                }
                            }
                        }
                    };

                    appendTargets(_rollbackTargets);
                    if (!groupWildcard) {
                        appendTargets(_prependTargets);
                    }
                    if (!groupWildcard) {
                        auto propIt = _propagatedWriteRanges.find(resolvedColumn);
                        if (propIt != _propagatedWriteRanges.end()) {
                            for (const auto &range : propIt->second) {
                                appendRange(range);
                                if (groupWildcard) {
                                    break;
                                }
                            }
                        }
                    }

                    if (groupWildcard) {
                        break;
                    }

                    if (eqValues.size() == 1) {
                        auto expr = fmt::format("({}={})", keyColumn, eqValues.front());
                        if (seenConds.insert(expr).second) {
                            conds.push_back(std::move(expr));
                        }
                    } else if (eqValues.size() > 1) {
                        auto expr = fmt::format("({} IN ({}))", keyColumn, fmt::join(eqValues, ","));
                        if (seenConds.insert(expr).second) {
                            conds.push_back(std::move(expr));
                        }
                    }

                    if (!conds.empty()) {
                        whereColumns.push_back(fmt::format("({})", fmt::join(conds, " OR ")));
                    }
                }

                if (groupWildcard) {
                    isWildcard = true;
                    break;
                }

                if (!whereColumns.empty()) {
                    const bool isComposite =
                        projection.groupIndex < _groupIsComposite.size() && _groupIsComposite[projection.groupIndex];
                    whereGroups.push_back(fmt::format("({})", fmt::join(whereColumns, isComposite ? " AND " : " OR ")));
                }
            }

            if (isWildcard) {
                queries.emplace_back(fmt::format("TRUNCATE {}", tableName));
                queries.emplace_back(fmt::format("REPLACE INTO {} SELECT * FROM {}.{}", tableName, intermediateDB, tableName));
            } else if (changed && !whereGroups.empty()) {
                std::string _where = fmt::format("{}", fmt::join(whereGroups, " OR "));

                queries.emplace_back(fmt::format("DELETE FROM {} WHERE {}", tableName, _where));
                queries.emplace_back(fmt::format("REPLACE INTO {} SELECT * FROM {}.{} WHERE {}", tableName, intermediateDB, tableName, _where));
            }
        }

        queries.emplace_back("SET FOREIGN_KEY_CHECKS=1");

        return queries;
    }
    
    bool StateCluster::shouldReplay(gid_t gid, const StateCluster::TargetTransactionCache &cache) {
        const auto &read = cache.read;
        const auto &write = cache.write;
        
        
        const std::function<bool(ClusterType, const std::pair<std::string, StateRange> &)> containsGid = [this, gid](ClusterType type, const auto &pair) {
            const auto &columnName = pair.first;
            const auto &range = pair.second;
            
            const auto &cluster = _clusters.at(columnName);
            auto it = std::find_if(cluster.read.begin(), cluster.read.end(), [this, &range](const auto &pair) {
                return pair.first == range || StateRange::isIntersects(pair.first, range);
            });
            
            if (it != cluster.read.end()){
                // std::scoped_lock _lock(_clusterInsertionLock);
                const auto &gids = it->second;
                
                return gids.find(gid) != gids.end();
                /*
                if (gids.find(gid) != gids.end()) {
                    // FIXME: 속도 졸라느려지므로 아래 로그 제거해야 함
                    // _logger->debug("shouldReplay({}): matched with {} ({} - READ)", gid, range.MakeWhereQuery(columnName), type == READ ? "READ" : "WRITE");
                    return true;
                }
                 */
            }
            
            auto itWrite = std::find_if(cluster.write.begin(), cluster.write.end(), [this, &range](const auto &pair) {
                return pair.first == range || StateRange::isIntersects(pair.first, range);
            });
            
            if (itWrite != cluster.write.end()) {
                const auto &gids = itWrite->second;
                if (gids.find(gid) != gids.end()) {
                    // FIXME: 속도 졸라느려지므로 아래 로그 제거해야 함
                    // _logger->debug("shouldReplay({}): matched with {} ({} - WRITE)", gid, range.MakeWhereQuery(columnName), type == READ ? "READ" : "WRITE");
                    return true;
                }
            }
            
            return false;
        };
        
        return (
            // std::any_of(read.begin(), read.end(), [&containsGid](const auto &pair) { return containsGid(READ, pair); }) ||
            std::any_of(write.begin(), write.end(), [&containsGid](const auto &pair) { return containsGid(WRITE, pair); })
        );
    }

    void StateCluster::Cluster::toProtobuf(ultraverse::state::v2::proto::StateClusterCluster *out) const {
        if (out == nullptr) {
            return;
        }

        out->Clear();

        for (const auto &pair : read) {
            auto *entry = out->add_read();
            pair.first.toProtobuf(entry->mutable_range());
            for (const auto gid : pair.second) {
                entry->add_gids(gid);
            }
        }

        for (const auto &pair : write) {
            auto *entry = out->add_write();
            pair.first.toProtobuf(entry->mutable_range());
            for (const auto gid : pair.second) {
                entry->add_gids(gid);
            }
        }
    }

    void StateCluster::Cluster::fromProtobuf(const ultraverse::state::v2::proto::StateClusterCluster &msg) {
        read.clear();
        write.clear();

        for (const auto &entry : msg.read()) {
            StateRange range;
            range.fromProtobuf(entry.range());
            std::unordered_set<gid_t> gids;
            gids.reserve(static_cast<size_t>(entry.gids_size()));
            for (const auto gid : entry.gids()) {
                gids.insert(gid);
            }
            read.emplace(std::move(range), std::move(gids));
        }

        for (const auto &entry : msg.write()) {
            StateRange range;
            range.fromProtobuf(entry.range());
            std::unordered_set<gid_t> gids;
            gids.reserve(static_cast<size_t>(entry.gids_size()));
            for (const auto gid : entry.gids()) {
                gids.insert(gid);
            }
            write.emplace(std::move(range), std::move(gids));
        }

        rebuildNonPointIndex();
    }

    void StateCluster::toProtobuf(ultraverse::state::v2::proto::StateCluster *out) const {
        if (out == nullptr) {
            return;
        }

        out->Clear();
        auto *clusters = out->mutable_clusters();
        clusters->clear();

        for (const auto &pair : _clusters) {
            auto &clusterMsg = (*clusters)[pair.first];
            pair.second.toProtobuf(&clusterMsg);
        }
    }

    void StateCluster::fromProtobuf(const ultraverse::state::v2::proto::StateCluster &msg) {
        _clusters.clear();
        for (const auto &pair : msg.clusters()) {
            Cluster cluster;
            cluster.fromProtobuf(pair.second);
            _clusters.emplace(pair.first, std::move(cluster));
        }
    }
}
