#include <algorithm>
#include <atomic>
#include <cctype>
#include <condition_variable>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <fstream>
#include <limits>
#include <optional>
#include <sstream>
#include <pthread.h>
#include <signal.h>

#include <fmt/ranges.h>

#include <nlohmann/json.hpp>

#include <libultparser/libultparser.h>
#include <ultparser_query.pb.h>

#include "mariadb/state/new/Transaction.hpp"
#include "mariadb/state/new/ColumnDependencyGraph.hpp"
#include "mariadb/state/new/StateLogWriter.hpp"
#include "mariadb/state/StateHash.hpp"

#include "mariadb/DBHandle.hpp"
#include "mariadb/DBEvent.hpp"

#include "mariadb/binlog/BinaryLogSequentialReader.hpp"

#include "mariadb/state/new/ProcLogReader.hpp"
#include "mariadb/state/new/ProcMatcher.hpp"

#include "base/TaskExecutor.hpp"
#include "config/UltraverseConfig.hpp"
#include "utils/log.hpp"
#include "utils/StringUtil.hpp"
#include "Application.hpp"



using namespace ultraverse;


struct PendingTransaction {
    std::shared_ptr<state::v2::Transaction> transaction;
    
    std::queue<
        std::shared_ptr<std::promise<
            std::shared_ptr<state::v2::Query>
        >>
    > queries;
    
    std::queue<std::shared_ptr<state::v2::Query>> queryObjs;
    
    std::unordered_map<uint64_t, std::shared_ptr<mariadb::TableMapEvent>> tableMaps;
    
    std::shared_ptr<ProcCall> procCall;
    std::mutex _procCallMutex;
    
    std::shared_ptr<mariadb::TransactionIDEvent> tidEvent;

    state::v2::Query::StatementContext statementContext;
    
    bool flag1 = false;
    std::string tmp;
};

struct RowQueryTaskInput {
    std::string database;
    std::string statement;
    std::vector<StateItem> itemSet;
    std::vector<StateItem> updateSet;
};

struct RowQueryParseResult {
    std::vector<StateItem> readSet;
    std::vector<StateItem> writeSet;
    state::v2::ColumnSet readColumns;
    state::v2::ColumnSet writeColumns;
    std::vector<StateItem> varMap;
    bool isProcedureHint = false;
};


class StateLogWriterApp: public ultraverse::Application {
public:
    StateLogWriterApp():
        Application(),

        _logger(createLogger("statelogd"))
    {
    }
    
    std::string optString() override {
        return "c:vVh";
    }
    
    int main() override {
        if (isArgSet('h')) {
            std::cout <<
            "statelogd - state-logging daemon\n"
            "\n"
            "Usage: statelogd -c CONFIG_FILE [-v|-V] [-h]\n"
            "\n"
            "Options:\n"
            "    -c file        JSON config file path (required)\n"
            "    -v             set logger level to DEBUG\n"
            "    -V             set logger level to TRACE\n"
            "    -h             print this help and exit\n";

            return 0;
        }
    
        if (isArgSet('v')) {
            setLogLevel(spdlog::level::debug);
        }
    
        if (isArgSet('V')) {
            setLogLevel(spdlog::level::trace);
        }

        if (!isArgSet('c')) {
            _logger->error("config file must be specified (-c)");
            return 1;
        }

        auto configOpt = ultraverse::config::UltraverseConfig::loadFromFile(getArg('c'));
        if (!configOpt) {
            _logger->error("failed to load config file");
            return 1;
        }
        const auto &config = *configOpt;

        _binlogIndexPath = config.binlog.path + "/" + config.binlog.indexName;
        _stateLogName = config.stateLog.path + "/" + config.stateLog.name;
        _keyColumnGroups = utility::parseKeyColumnGroups(config.keyColumns);
        _keyColumns = utility::flattenKeyColumnGroups(_keyColumnGroups);
        {
            std::unordered_set<std::string> seenKeys;
            seenKeys.reserve(_keyColumns.size() + config.columnAliases.size());
            for (const auto &kc : _keyColumns) {
                seenKeys.insert(utility::toLower(kc));
            }
            for (const auto &aliasEntry : config.columnAliases) {
                const auto lowered = utility::toLower(aliasEntry.first);
                if (!lowered.empty() && seenKeys.insert(lowered).second) {
                    _keyColumns.push_back(lowered);
                }
            }
        }
        _threadNum = config.statelogd.threadCount > 0
            ? config.statelogd.threadCount
            : std::thread::hardware_concurrency() + 1;
        _printTransactions = std::find(config.statelogd.developmentFlags.begin(),
            config.statelogd.developmentFlags.end(), "print-gids") != config.statelogd.developmentFlags.end();
        _printQueries = std::find(config.statelogd.developmentFlags.begin(),
            config.statelogd.developmentFlags.end(), "print-queries") != config.statelogd.developmentFlags.end();
        _procedureLogPath = config.statelogd.procedureLogPath;
        _oneshotMode = config.statelogd.oneshotMode;

        if (_threadNum <= 0) {
            _threadNum = 1;
        }
        _taskExecutor = std::make_unique<TaskExecutor>(_threadNum);

        writerMain();
        return 0;
    }
    
    int64_t currentThreadId() {
        auto threadId = std::this_thread::get_id();
        std::hash<std::thread::id> hasher;
        
        return hasher(threadId);
    }
    
    void requestStopFromSignal() {
        _stopRequested.store(true, std::memory_order_release);
        {
            std::lock_guard<std::mutex> lock(_binlogMutex);
            if (_binlogReader != nullptr) {
                _binlogReader->terminate();
            }
        }
        _txnQueueCv.notify_all();
    }

    void writerMain() {
        {
            std::lock_guard<std::mutex> lock(_binlogMutex);
            _binlogReader = std::make_unique<mariadb::BinaryLogSequentialReader>(".", _binlogIndexPath);
            if (_stopRequested.load(std::memory_order_acquire)) {
                _binlogReader->terminate();
            }
        }
        _binlogReader->setPollDisabled(_oneshotMode);

        if (!_procedureLogPath.empty()) {
            _procLogReader = std::make_unique<state::v2::ProcLogReader>();
            _procLogReader->open(".", _procedureLogPath);
        }


        _stateLogWriter = std::make_unique<state::v2::StateLogWriter>(".", _stateLogName);

        // _pendingTxn = std::make_shared<state::v2::Transaction>();
        // _pendingQuery = std::make_shared<state::v2::Query>();
        
        _writerThread = std::thread([this]() {
            while (true) {
                std::shared_ptr<std::promise<std::shared_ptr<state::v2::Transaction>>> promise;
                {
                    std::unique_lock<std::mutex> lock(_txnQueueMutex);
                    _txnQueueCv.wait(lock, [this]() {
                        return _terminateRequested.load(std::memory_order_acquire)
                            || !_pendingTransactions.empty();
                    });
                    if (_pendingTransactions.empty()) {
                        if (_terminateRequested.load(std::memory_order_acquire)) {
                            return;
                        }
                        continue;
                    }
                    promise = std::move(_pendingTransactions.front());
                    _pendingTransactions.pop();
                }
                _txnQueueCv.notify_all();

                auto transaction = std::move(promise->get_future().get());

                if (transaction != nullptr) {
                    if (_printTransactions) {
                        _logger->info("writing transaction gid {} (queries: {})",
                                      transaction->gid(),
                                      transaction->queries().size());
                    }

                    if (_printQueries) {
                        size_t queryIndex = 0;
                        for (const auto &query: transaction->queries()) {
                            _logger->info("gid {} query[{}]: {}",
                                          transaction->gid(),
                                          queryIndex++,
                                          query->statement());
                        }
                    }
                }
                *_stateLogWriter << *transaction;
            }
        });

        if (!_checkpointPath.empty()) {
            _stateLogWriter->open(std::ios::out | std::ios::binary | std::ios::app);
            _logger->info("ultraverse state loaded: {}", _checkpointPath);
            int pos = 0;
            std::ifstream is(_checkpointPath, std::ios::binary);
            if (is) {
                _logger->warn("checkpoint restore is not supported with protobuf-based logs yet");

                _logger->info("gid: {}", _gid);
            } else {
                throw std::runtime_error(
                        fmt::format("cannot find file {}.", _checkpointPath)
                );
            }
            if (_gid >= _binlogReader->logFileListSize()) {
                _gid = _binlogReader->logFileListSize() - 1;
            }
            _binlogReader->seek(_gid, pos);
        }
        else {
            _stateLogWriter->open(std::ios::out | std::ios::binary);
        }

        std::shared_ptr<mariadb::RowQueryEvent> pendingRowQueryEvent;
        gid_t global_gid = 0;
        std::shared_ptr<PendingTransaction> currentTransaction = std::make_shared<PendingTransaction>();

        while (true) {
            if (_stopRequested.load(std::memory_order_acquire)) {
                break;
            }
            if (!_binlogReader->next()) {
                break;
            }
            auto event = _binlogReader->currentEvent();

            if (event == nullptr) {
                continue;
            }
            
            switch (event->eventType()) {
                case event_type::QUERY: {
                    auto queryEvent = std::dynamic_pointer_cast<mariadb::QueryEvent>(event);
                    if (queryEvent == nullptr) {
                        break;
                    }

                    const auto &statement = queryEvent->statement();
                    if (statement == "ROLLBACK") {
                        currentTransaction = std::make_shared<PendingTransaction>();
                        pendingRowQueryEvent = nullptr;
                        break;
                    }
                    if (statement == "COMMIT") {
                        if (!currentTransaction->queries.empty()) {
                            gid_t gid = global_gid++;
                            auto pendingTxn = _taskExecutor->post<std::shared_ptr<state::v2::Transaction>>(
                                [this, currentTransaction = std::move(currentTransaction), gid]() {
                                    while (!currentTransaction->queries.empty()) {
                                        auto promise = std::move(currentTransaction->queries.front());
                                        currentTransaction->queries.pop();

                                        currentTransaction->queryObjs.push(
                                            promise->get_future().get()
                                        );
                                    }

                                    return processTransactionIDEvent(currentTransaction, gid);
                                });
                            {
                                std::unique_lock<std::mutex> lock(_txnQueueMutex);
                                _txnQueueCv.wait(lock, [this]() {
                                    return _pendingTransactions.size() < kMaxPendingTransactions;
                                });
                                _pendingTransactions.push(std::move(pendingTxn));
                            }
                            _txnQueueCv.notify_one();
                        }
                        currentTransaction = std::make_shared<PendingTransaction>();
                        pendingRowQueryEvent = nullptr;
                        break;
                    }
                    if (statement == "BEGIN") {
                        currentTransaction->statementContext.clear();
                        break;
                    }

                    auto ctx = currentTransaction->statementContext;
                    currentTransaction->statementContext.clear();
                    auto promise = _taskExecutor->post<std::shared_ptr<state::v2::Query>>(
                        [this, queryEvent, ctx]() mutable {
                            return processQueryEvent(queryEvent, &ctx);
                        });
                    currentTransaction->queries.push(std::move(promise));
                }
                    break;
                case event_type::TXNID: {
                    currentTransaction->tidEvent = std::dynamic_pointer_cast<mariadb::TransactionIDEvent>(event);
                    gid_t gid = global_gid++;
                    auto pendingTxn = _taskExecutor->post<std::shared_ptr<state::v2::Transaction>>(
                        [this, currentTransaction = std::move(currentTransaction), gid]() {
                            while (!currentTransaction->queries.empty()) {
                                auto promise = std::move(currentTransaction->queries.front());
                                currentTransaction->queries.pop();
                                
                                currentTransaction->queryObjs.push(
                                    promise->get_future().get()
                                );
                            }
                            
                            return processTransactionIDEvent(currentTransaction, gid);
                        });
                    {
                        std::unique_lock<std::mutex> lock(_txnQueueMutex);
                        _txnQueueCv.wait(lock, [this]() {
                            return _pendingTransactions.size() < kMaxPendingTransactions;
                        });
                        _pendingTransactions.push(std::move(pendingTxn));
                    }
                    _txnQueueCv.notify_one();
                    
                    currentTransaction = std::make_shared<PendingTransaction>();
                }
                    break;
                case event_type::INTVAR: {
                    auto intVarEvent = std::dynamic_pointer_cast<mariadb::IntVarEvent>(event);
                    if (intVarEvent == nullptr) {
                        break;
                    }
                    if (intVarEvent->type() == mariadb::IntVarEvent::LAST_INSERT_ID) {
                        currentTransaction->statementContext.hasLastInsertId = true;
                        currentTransaction->statementContext.lastInsertId = intVarEvent->value();
                    } else if (intVarEvent->type() == mariadb::IntVarEvent::INSERT_ID) {
                        currentTransaction->statementContext.hasInsertId = true;
                        currentTransaction->statementContext.insertId = intVarEvent->value();
                    }
                }
                    break;
                case event_type::RAND: {
                    auto randEvent = std::dynamic_pointer_cast<mariadb::RandEvent>(event);
                    if (randEvent == nullptr) {
                        break;
                    }
                    currentTransaction->statementContext.hasRandSeed = true;
                    currentTransaction->statementContext.randSeed1 = randEvent->seed1();
                    currentTransaction->statementContext.randSeed2 = randEvent->seed2();
                }
                    break;
                case event_type::USER_VAR: {
                    auto userVarEvent = std::dynamic_pointer_cast<mariadb::UserVarEvent>(event);
                    if (userVarEvent == nullptr) {
                        break;
                    }
                    state::v2::Query::UserVar userVar;
                    userVar.name = userVarEvent->name();
                    userVar.type = static_cast<state::v2::Query::UserVar::ValueType>(userVarEvent->type());
                    userVar.isNull = userVarEvent->isNull();
                    userVar.isUnsigned = userVarEvent->isUnsigned();
                    userVar.charset = userVarEvent->charset();
                    userVar.value = userVarEvent->value();
                    currentTransaction->statementContext.userVars.emplace_back(std::move(userVar));
                }
                    break;
                // row events
                case event_type::TABLE_MAP:
                    processTableMapEvent(currentTransaction, std::dynamic_pointer_cast<mariadb::TableMapEvent>(event));
                    break;
                case event_type::ROW_EVENT: {
                    auto rowEvent = std::dynamic_pointer_cast<mariadb::RowEvent>(event);
                    if (rowEvent == nullptr) {
                        _logger->warn("ROW_EVENT cast failed; skipping");
                        break;
                    }
                    auto tableMapIt = currentTransaction->tableMaps.find(rowEvent->tableId());
                    if (tableMapIt == currentTransaction->tableMaps.end() || tableMapIt->second == nullptr) {
                        if (!_warnedMissingTableMap) {
                            _logger->warn("ROW_EVENT missing TABLE_MAP for table id {}; skipping row event", rowEvent->tableId());
                            _warnedMissingTableMap = true;
                        }
                        if (rowEvent->flags() & 1) {
                            pendingRowQueryEvent = nullptr;
                        }
                        break;
                    }
                    auto tableMapEvent = tableMapIt->second;

                    auto promise = std::make_shared<std::promise<std::shared_ptr<state::v2::Query>>>();
                    /*
                    auto promise = _taskExecutor.post<std::shared_ptr<state::v2::Query>>([this, currentTransaction, rowEvent = std::move(rowEvent), pendingRowQueryEvent, tableMapEvent]() {
                        auto pendingQuery = std::make_shared<state::v2::Query>();
                        
                        processRowEvent(
                            currentTransaction,
                            rowEvent,
                            pendingRowQueryEvent,
                            pendingQuery,
                            tableMapEvent
                        );
                        // processRowQueryEvent(pendingRowQueryEvent, pendingQuery);
                        
                        return pendingQuery;
                    });
                     */
                    auto pendingQuery = std::make_shared<state::v2::Query>();
                    RowQueryTaskInput rowQueryTaskInput;
                    RowQueryTaskInput *rowQueryTaskInputPtr = pendingRowQueryEvent != nullptr
                        ? &rowQueryTaskInput
                        : nullptr;

                    const bool processed = processRowEvent(
                        currentTransaction,
                        rowEvent,
                        pendingRowQueryEvent,
                        pendingQuery,
                        tableMapEvent,
                        &currentTransaction->statementContext,
                        rowQueryTaskInputPtr
                    );
                    // processRowQueryEvent(pendingRowQueryEvent, pendingQuery);
                    if (processed) {
                        if (pendingRowQueryEvent != nullptr) {
                            auto rowQueryPromise = _taskExecutor->post<std::shared_ptr<state::v2::Query>>(
                                [this,
                                 transaction = currentTransaction,
                                 pendingQuery,
                                 rowQueryTaskInput = std::move(rowQueryTaskInput)]() mutable {
                                    auto result = parseRowQueryEvent(std::move(rowQueryTaskInput));

                                    pendingQuery->readSet().insert(
                                        pendingQuery->readSet().end(),
                                        result.readSet.begin(), result.readSet.end()
                                    );
                                    pendingQuery->writeSet().insert(
                                        pendingQuery->writeSet().end(),
                                        result.writeSet.begin(), result.writeSet.end()
                                    );
                                    pendingQuery->readColumns().insert(
                                        result.readColumns.begin(), result.readColumns.end()
                                    );
                                    pendingQuery->writeColumns().insert(
                                        result.writeColumns.begin(), result.writeColumns.end()
                                    );
                                    pendingQuery->varMap().insert(
                                        pendingQuery->varMap().end(),
                                        result.varMap.begin(), result.varMap.end()
                                    );

                                    if (result.isProcedureHint) {
                                        std::scoped_lock lock(transaction->_procCallMutex);
                                        assert(transaction->procCall == nullptr);
                                        transaction->procCall = prepareProcedureCall(pendingQuery->writeSet());
                                    }

                                    return pendingQuery;
                                });
                            currentTransaction->queries.push(std::move(rowQueryPromise));
                        } else {
                            promise->set_value(pendingQuery);
                            currentTransaction->queries.push(promise);
                        }
                    }
                    if (rowEvent->flags() & 1) {
                        pendingRowQueryEvent = nullptr;
                    }
                }
                    break;
                case event_type::ROW_QUERY:
                    pendingRowQueryEvent = std::dynamic_pointer_cast<mariadb::RowQueryEvent>(event);
                    break;
                    
                default:
                    break;
            }
            
            if (_stopRequested.load(std::memory_order_acquire)) {
                break;
            }
        }

        requestStop();
        
        if (_writerThread.joinable()) {
            _writerThread.join();
        }
        
        _stateLogWriter->close();
        {
            std::lock_guard<std::mutex> lock(_binlogMutex);
            _binlogReader.reset();
        }
    }
    
    /**
     * inserts pending query object to transaction
     */
    void finalizeQuery() {
    }
    
    std::shared_ptr<state::v2::Transaction> finalizeTransaction(std::shared_ptr<PendingTransaction> transaction) {
        auto transactionObj = std::make_shared<state::v2::Transaction>();
        
        auto &queries = transaction->queryObjs;
        bool containsDDL = false;
        
        while (!queries.empty()) {
            auto pendingQuery = std::move(queries.front());
            queries.pop();
            
            if (pendingQuery == nullptr) {
                continue;
            }

            if (pendingQuery->flags() & state::v2::Query::FLAG_IS_DDL) {
                containsDDL = true;
            }
            
            // auto pendingQuery = promise->get_future().get();
            
            *transactionObj << pendingQuery;
        }

        if (containsDDL) {
            transactionObj->setFlags(transactionObj->flags() | state::v2::Transaction::FLAG_CONTAINS_DDL);
        }
        
        return std::move(transactionObj);
    }
    
    std::shared_ptr<state::v2::Transaction> finalizeTransaction(std::shared_ptr<PendingTransaction> transaction, std::shared_ptr<ProcCall> procCall) {
        assert(procCall != nullptr);
        
        auto transactionObj = std::make_shared<state::v2::Transaction>();
        auto &queries = transaction->queryObjs;
        bool containsDDL = false;

        std::vector<StateItem> mergedReadSet;
        std::vector<StateItem> mergedWriteSet;
        state::v2::ColumnSet mergedReadColumns;
        state::v2::ColumnSet mergedWriteColumns;
        
        auto procMatcher = procedureDefinition(procCall->procName());
        
        if (procMatcher == nullptr) {
            _logger->error("procedure definition for {} is not available!", procCall->procName());
            
            // process as normal transaction
            return finalizeTransaction(transaction);
        }

        std::vector<state::v2::Query::UserVar> inoutVars;
        const auto callStatement = buildCallStatement(*procCall, *procMatcher, &inoutVars);
        if (procCall->statements().empty()) {
            procCall->statements().push_back(callStatement);
        } else {
            procCall->statements()[0] = callStatement;
        }
        
        std::shared_ptr<state::v2::Query> firstQuery;
        std::shared_ptr<state::v2::Query> hintQuery;
        std::shared_ptr<state::v2::Query> firstContextQuery;
        
        while (!queries.empty()) {
            auto pendingQuery = std::move(queries.front());
            queries.pop();
            
            if (pendingQuery == nullptr) {
                continue;
            }
            
            if (isProcedureHint(pendingQuery->statement())) {
                if (hintQuery == nullptr) {
                    hintQuery = pendingQuery;
                }
                continue;
            }
            
            if (firstQuery == nullptr) {
                firstQuery = pendingQuery;
            }
            if (firstContextQuery == nullptr && pendingQuery->hasStatementContext()) {
                firstContextQuery = pendingQuery;
            }
            
            if (pendingQuery->flags() & state::v2::Query::FLAG_IS_DDL) {
                containsDDL = true;
            }

            mergedReadSet.insert(
                mergedReadSet.end(),
                pendingQuery->readSet().begin(), pendingQuery->readSet().end()
            );
            mergedWriteSet.insert(
                mergedWriteSet.end(),
                pendingQuery->writeSet().begin(), pendingQuery->writeSet().end()
            );
            mergedReadColumns.insert(
                pendingQuery->readColumns().begin(), pendingQuery->readColumns().end()
            );
            mergedWriteColumns.insert(
                pendingQuery->writeColumns().begin(), pendingQuery->writeColumns().end()
            );
        }
        
        {
            auto procCallQuery = std::make_shared<state::v2::Query>();
            procCallQuery->setStatement(callStatement);
            if (firstQuery != nullptr) {
                procCallQuery->setDatabase(firstQuery->database());
                procCallQuery->setTimestamp(firstQuery->timestamp());
            } else if (hintQuery != nullptr) {
                procCallQuery->setDatabase(hintQuery->database());
                procCallQuery->setTimestamp(hintQuery->timestamp());
            }
            if (firstContextQuery != nullptr && firstContextQuery->hasStatementContext()) {
                procCallQuery->setStatementContext(firstContextQuery->statementContext());
            }
            procCallQuery->setFlags(state::v2::Query::FLAG_IS_PROCCALL_QUERY);
            if (!inoutVars.empty()) {
                auto &context = procCallQuery->statementContext();
                context.userVars.insert(context.userVars.end(), inoutVars.begin(), inoutVars.end());
            }

            auto initialVariables = procCall->buildInitialVariables(*procMatcher);
            auto traceResult = procMatcher->trace(initialVariables, _keyColumns);

            if (!traceResult.unresolvedVars.empty()) {
                _logger->warn("procedure {} has unresolved variables: {}",
                              procCall->procName(),
                              fmt::join(traceResult.unresolvedVars, ", "));
            }

            procCallQuery->readSet().insert(
                procCallQuery->readSet().end(),
                traceResult.readSet.begin(), traceResult.readSet.end()
            );
            procCallQuery->writeSet().insert(
                procCallQuery->writeSet().end(),
                traceResult.writeSet.begin(), traceResult.writeSet.end()
            );

            procCallQuery->readSet().insert(
                procCallQuery->readSet().end(),
                mergedReadSet.begin(), mergedReadSet.end()
            );
            procCallQuery->writeSet().insert(
                procCallQuery->writeSet().end(),
                mergedWriteSet.begin(), mergedWriteSet.end()
            );

            procCallQuery->readColumns().insert(procMatcher->readSet().begin(), procMatcher->readSet().end());
            procCallQuery->writeColumns().insert(procMatcher->writeSet().begin(), procMatcher->writeSet().end());

            procCallQuery->readColumns().insert(mergedReadColumns.begin(), mergedReadColumns.end());
            procCallQuery->writeColumns().insert(mergedWriteColumns.begin(), mergedWriteColumns.end());
            
            *transactionObj << procCallQuery;
            
            
            transactionObj->setFlags(
                transactionObj->flags() | state::v2::Transaction::FLAG_IS_PROCEDURE_CALL
            );
        }

        if (containsDDL) {
            transactionObj->setFlags(transactionObj->flags() | state::v2::Transaction::FLAG_CONTAINS_DDL);
        }
        
        // transactionObj->setGid(_gid++);
        
        return std::move(transactionObj);
    }
    
    std::shared_ptr<state::v2::Query> processQueryEvent(
        std::shared_ptr<mariadb::QueryEvent> event,
        state::v2::Query::StatementContext *statementContext
    ) {
        auto pendingQuery = std::make_shared<state::v2::Query>();
        
        pendingQuery->setTimestamp(event->timestamp());
        pendingQuery->setDatabase(event->database());
        pendingQuery->setStatement(event->statement());

        if (statementContext != nullptr && !statementContext->empty()) {
            pendingQuery->setStatementContext(*statementContext);
            statementContext->clear();
        }

        if (!event->parse()) {
            _logger->warn("cannot parse SQL statement: {}", event->statement());
            return pendingQuery;
        }

        if (event->isDDL()) {
            pendingQuery->setFlags(
                pendingQuery->flags() |
                state::v2::Query::FLAG_IS_DDL
            );
        }

        event->buildRWSet(_keyColumns);

        pendingQuery->readSet().insert(
            pendingQuery->readSet().end(),
            event->readSet().begin(), event->readSet().end()
        );
        pendingQuery->writeSet().insert(
            pendingQuery->writeSet().end(),
            event->writeSet().begin(), event->writeSet().end()
        );

        {
            state::v2::ColumnSet readColumns;
            state::v2::ColumnSet writeColumns;
            event->columnRWSet(readColumns, writeColumns);
            pendingQuery->readColumns().insert(readColumns.begin(), readColumns.end());
            pendingQuery->writeColumns().insert(writeColumns.begin(), writeColumns.end());
        }

        /*
        tr->setFlags(
            _pendingTxn->flags() |
            state::v2::Transaction::FLAG_CONTAINS_DDL
        );
         */

        /*
        pendingTxn->setFlags(
            _pendingTxn->flags() |
            state::v2::Transaction::FLAG_UNRELIABLE_HASH
        );
         */
        
        return pendingQuery;
        /*
        
        *_pendingTxn << pendingQuery;
        _pendingTxn->setXid(0);
        _pendingTxn->setGid(_gid++);
        *_stateLogWriter << *_pendingTxn;
        _pendingTxn = std::make_shared<state::v2::Transaction>();
         */
    }
    
    std::shared_ptr<state::v2::Transaction> processTransactionIDEvent(std::shared_ptr<PendingTransaction> transaction, gid_t gid) {
        if (transaction->tidEvent == nullptr) {
            if (transaction->procCall != nullptr) {
                _logger->debug("COMMIT-finalized procedure transaction (no XID): gid {}", gid);
            } else {
                _logger->debug("COMMIT-finalized transaction (no XID): gid {}", gid);
            }
        } else {
            _logger->info("Transaction ID #{} processed.", transaction->tidEvent->transactionId());
        }
        
        if (transaction->procCall != nullptr) {
            auto transactionObj = finalizeTransaction(transaction, transaction->procCall);
            transactionObj->setGid(gid);

            if (_printTransactions) {
                if (transaction->tidEvent == nullptr) {
                    _logger->info("processed transaction gid {}", gid);
                } else {
                    _logger->info("processed transaction gid {} (xid {})", gid, transaction->tidEvent->transactionId());
                }
            }
            
            return transactionObj;
        } else {
            auto transactionObj = finalizeTransaction(transaction);
            transactionObj->setGid(gid);

            if (_printTransactions) {
                if (transaction->tidEvent == nullptr) {
                    _logger->info("processed transaction gid {}", gid);
                } else {
                    _logger->info("processed transaction gid {} (xid {})", gid, transaction->tidEvent->transactionId());
                }
            }
            
            return transactionObj;
        }
    }
    
    void processTableMapEvent(std::shared_ptr<PendingTransaction> transaction, std::shared_ptr<mariadb::TableMapEvent> event) {
        // std::scoped_lock<std::mutex> _scopedLock(_tableMapMutex);
        // _logger->debug("[ROW] read table map event: table id {} will be mapped with {}.{}", event->tableId(), event->database(), event->table());
        
        auto it = std::find_if(transaction->tableMaps.begin(), transaction->tableMaps.end(), [&event](auto &prevEvent) {
            return (
                prevEvent.second->database() == event->database() &&
                prevEvent.second->table() == event->table()
            );
        });
        
        if (it != transaction->tableMaps.end()) {
            transaction->tableMaps.erase(it);
        }
       
        transaction->tableMaps[event->tableId()] = event;
    }
    
    bool processRowEvent(std::shared_ptr<PendingTransaction> transaction,
                         std::shared_ptr<mariadb::RowEvent> event,
                         std::shared_ptr<mariadb::RowQueryEvent> rowQueryEvent,
                         std::shared_ptr<state::v2::Query> pendingQuery,
                         std::shared_ptr<mariadb::TableMapEvent> tableMapEvent,
                         state::v2::Query::StatementContext *statementContext,
                         RowQueryTaskInput *rowQueryTaskInput) {
        if (event == nullptr || tableMapEvent == nullptr) {
            return false;
        }

        event->mapToTable(*tableMapEvent);

        switch (event->type()) {
            case mariadb::RowEvent::INSERT:
                pendingQuery->setType(state::v2::Query::INSERT);
                break;
            case mariadb::RowEvent::DELETE:
                pendingQuery->setType(state::v2::Query::DELETE);
                break;
            case mariadb::RowEvent::UPDATE:
                pendingQuery->setType(state::v2::Query::UPDATE);
                break;
        }

        pendingQuery->setTimestamp(event->timestamp());
        pendingQuery->setAffectedRows(event->affectedRows());
        if (rowQueryEvent != nullptr) {
            pendingQuery->setStatement(rowQueryEvent->statement());
        } else {
            if (!_warnedMissingRowQuery) {
                _logger->warn("ROW_QUERY missing; using row image only for ROW_EVENT processing");
                _warnedMissingRowQuery = true;
            }
            pendingQuery->setStatement("");
        }
        pendingQuery->setDatabase(tableMapEvent->database());
        
        
        if (!(event->flags() & 1)) {
            pendingQuery->setFlags(pendingQuery->flags() | state::v2::Query::FLAG_IS_CONTINUOUS);
        }

        if (statementContext != nullptr && !statementContext->empty()) {
            pendingQuery->setStatementContext(*statementContext);
            if (event->flags() & 1) {
                statementContext->clear();
            }
        }

        if (rowQueryEvent != nullptr) {
            if (rowQueryTaskInput != nullptr) {
                rowQueryTaskInput->database = pendingQuery->database();
                rowQueryTaskInput->statement = rowQueryEvent->statement();
                rowQueryTaskInput->itemSet = event->itemSet();
                rowQueryTaskInput->updateSet = event->updateSet();
            }
        } else {
            auto appendItems = [](const std::vector<StateItem> &items, std::vector<StateItem> &target) {
                target.insert(target.end(), items.begin(), items.end());
            };
            auto appendColumns = [](const std::vector<StateItem> &items, state::v2::ColumnSet &target) {
                for (const auto &item : items) {
                    target.insert(item.name);
                }
            };

            switch (event->type()) {
                case mariadb::RowEvent::INSERT:
                    appendItems(event->itemSet(), pendingQuery->writeSet());
                    appendItems(event->itemSet(), pendingQuery->readSet());
                    appendColumns(event->itemSet(), pendingQuery->writeColumns());
                    appendColumns(event->itemSet(), pendingQuery->readColumns());
                    break;
                case mariadb::RowEvent::DELETE:
                    appendItems(event->itemSet(), pendingQuery->readSet());
                    appendItems(event->itemSet(), pendingQuery->writeSet());
                    appendColumns(event->itemSet(), pendingQuery->readColumns());
                    appendColumns(event->itemSet(), pendingQuery->writeColumns());
                    break;
                case mariadb::RowEvent::UPDATE:
                    appendItems(event->updateSet(), pendingQuery->readSet());
                    appendItems(event->itemSet(), pendingQuery->writeSet());
                    appendColumns(event->updateSet(), pendingQuery->readColumns());
                    appendColumns(event->itemSet(), pendingQuery->writeColumns());
                    break;
            }
        }

        return true;
    }

    RowQueryParseResult parseRowQueryEvent(RowQueryTaskInput taskInput) {
        RowQueryParseResult result;
        mariadb::QueryEvent dummyEvent(taskInput.database, taskInput.statement, 0);

        dummyEvent.itemSet().insert(
            dummyEvent.itemSet().end(),
            std::make_move_iterator(taskInput.itemSet.begin()),
            std::make_move_iterator(taskInput.itemSet.end())
        );

        dummyEvent.itemSet().insert(
            dummyEvent.itemSet().end(),
            std::make_move_iterator(taskInput.updateSet.begin()),
            std::make_move_iterator(taskInput.updateSet.end())
        );

        if (!dummyEvent.parse()) {
            _logger->warn("cannot parse ROW_QUERY statement: {}", taskInput.statement);
        }
        dummyEvent.buildRWSet(_keyColumns);

        result.readSet = std::move(dummyEvent.readSet());
        result.writeSet = std::move(dummyEvent.writeSet());
        result.varMap = std::move(dummyEvent.variableSet());

        dummyEvent.columnRWSet(result.readColumns, result.writeColumns);
        result.isProcedureHint = isProcedureHint(taskInput.statement);

        return result;
    }
    
    void terminateProcess() {
        std::string checkpointPath = _stateLogName.substr(0, _stateLogName.find_last_of('.')) + ".ultchkpoint";
        int pos = _binlogReader->pos();
        _logger->info("ultraverse state saved: {}", checkpointPath);
        std::ofstream os(checkpointPath, std::ios::binary);
        if (os.is_open()) {
            _logger->warn("checkpoint save is not supported with protobuf-based logs yet");
            os.close();
        }

    }

    bool isProcedureHint(const std::string &statement) {
        return statement.find("INSERT INTO __ULTRAVERSE_PROCEDURE_HINT") == 0;
    }

    std::optional<StateData> findProcedureHintValue(
        const std::vector<StateItem> &items,
        const std::string &column
    ) {
        const std::string table = "__ultraverse_procedure_hint";
        const std::string target = table + "." + column;
        const std::string suffix = "." + column;
        for (const auto &item : items) {
            if (item.data_list.empty()) {
                continue;
            }
            const std::string name = utility::toLower(item.name);
            if (name == target || name == column || name.ends_with(suffix)) {
                return item.data_list.front();
            }
        }
        return std::nullopt;
    }

    bool extractUint64(const StateData &data, uint64_t &out) {
        switch (data.Type()) {
            case en_column_data_int: {
                int64_t value = 0;
                if (!data.Get(value) || value < 0) {
                    return false;
                }
                out = static_cast<uint64_t>(value);
                return true;
            }
            case en_column_data_uint: {
                uint64_t value = 0;
                if (!data.Get(value)) {
                    return false;
                }
                out = value;
                return true;
            }
            case en_column_data_double: {
                double value = 0.0;
                if (!data.Get(value) || value < 0) {
                    return false;
                }
                out = static_cast<uint64_t>(value);
                return true;
            }
            case en_column_data_string:
            case en_column_data_decimal: {
                std::string value;
                if (!data.Get(value)) {
                    return false;
                }
                try {
                    out = std::stoull(value);
                } catch (const std::exception &) {
                    return false;
                }
                return true;
            }
            case en_column_data_null:
            default:
                return false;
        }
    }

    bool extractString(const StateData &data, std::string &out) {
        if (data.Type() == en_column_data_null) {
            return false;
        }
        if (data.Type() != en_column_data_string && data.Type() != en_column_data_decimal) {
            return false;
        }
        return data.Get(out);
    }

    std::optional<nlohmann::json> parseJsonObject(const std::string &payload, const std::string &label) {
        if (payload.empty()) {
            return nlohmann::json::object();
        }
        auto jsonObj = nlohmann::json::parse(payload, nullptr, false);
        if (jsonObj.is_discarded()) {
            _logger->error("failed to parse procedure hint {} JSON: {}", label, payload);
            return std::nullopt;
        }
        if (jsonObj.is_null()) {
            return nlohmann::json::object();
        }
        if (!jsonObj.is_object()) {
            _logger->error("procedure hint {} JSON must be an object: {}", label, payload);
            return std::nullopt;
        }
        return jsonObj;
    }

    std::map<std::string, StateData> jsonObjectToStateMap(const nlohmann::json &jsonObj) {
        std::map<std::string, StateData> result;

        for (auto it = jsonObj.begin(); it != jsonObj.end(); ++it) {
            const std::string key = it.key();
            const auto &elem = it.value();
            StateData data;

            switch (elem.type()) {
                case nlohmann::json::value_t::string: {
                    auto strval = elem.get<std::string>();
                    data.Set(strval.c_str(), strval.size());
                }
                    break;
                case nlohmann::json::value_t::boolean: {
                    bool value = elem.get<bool>();
                    data.Set(static_cast<int64_t>(value ? 1 : 0));
                }
                    break;
                case nlohmann::json::value_t::number_integer:
                    data.Set(elem.get<int64_t>());
                    break;
                case nlohmann::json::value_t::number_unsigned: {
                    const auto uval = elem.get<uint64_t>();
                    if (uval <= static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
                        data.Set(static_cast<int64_t>(uval));
                    } else {
                        data.Set(uval);
                    }
                }
                    break;
                case nlohmann::json::value_t::number_float:
                    data.Set(elem.get<double>());
                    break;
                case nlohmann::json::value_t::null:
                    data = StateData();
                    break;
                case nlohmann::json::value_t::array:
                case nlohmann::json::value_t::object: {
                    auto dumped = elem.dump();
                    _logger->warn("procedure hint value {} converted to JSON string", key);
                    data.Set(dumped.c_str(), dumped.size());
                }
                    break;
                default:
                    _logger->error("unsupported procedure hint value type for {}: {}", key, elem.type_name());
                    data = StateData();
                    break;
            }

            result.emplace(key, std::move(data));
        }

        return result;
    }

    std::string toHexLiteral(const std::string &input) {
        static const char *hex = "0123456789ABCDEF";
        std::string out;
        out.reserve(2 + input.size() * 2 + 1);
        out.push_back('X');
        out.push_back('\'');
        for (unsigned char ch : input) {
            out.push_back(hex[(ch >> 4) & 0x0F]);
            out.push_back(hex[ch & 0x0F]);
        }
        out.push_back('\'');
        return out;
    }

    std::string formatStateDataLiteral(const StateData &data) {
        switch (data.Type()) {
            case en_column_data_null:
                return "NULL";
            case en_column_data_int: {
                int64_t value = 0;
                data.Get(value);
                return std::to_string(value);
            }
            case en_column_data_uint: {
                uint64_t value = 0;
                data.Get(value);
                return std::to_string(value);
            }
            case en_column_data_double: {
                double value = 0.0;
                data.Get(value);
                std::ostringstream out;
                out << std::setprecision(std::numeric_limits<double>::max_digits10) << value;
                return out.str();
            }
            case en_column_data_decimal: {
                std::string value;
                if (data.Get(value)) {
                    return value;
                }
                return "NULL";
            }
            case en_column_data_string: {
                std::string value;
                if (data.Get(value)) {
                    return toHexLiteral(value);
                }
                return "NULL";
            }
            default:
                return "NULL";
        }
    }

    std::string encodeUint64LE(uint64_t value) {
        std::string out;
        out.resize(8);
        for (size_t i = 0; i < 8; i++) {
            out[i] = static_cast<char>(value & 0xFF);
            value >>= 8;
        }
        return out;
    }

    bool stateDataToUserVar(const StateData &data, state::v2::Query::UserVar &out) {
        out.isNull = false;
        out.isUnsigned = false;
        out.charset = 0;
        out.value.clear();

        switch (data.Type()) {
            case en_column_data_null:
                out.type = state::v2::Query::UserVar::STRING;
                out.isNull = true;
                return true;
            case en_column_data_int: {
                int64_t value = 0;
                if (!data.Get(value)) {
                    out.type = state::v2::Query::UserVar::STRING;
                    out.isNull = true;
                    return false;
                }
                out.type = state::v2::Query::UserVar::INT;
                out.isUnsigned = false;
                out.value = encodeUint64LE(static_cast<uint64_t>(value));
                return true;
            }
            case en_column_data_uint: {
                uint64_t value = 0;
                if (!data.Get(value)) {
                    out.type = state::v2::Query::UserVar::STRING;
                    out.isNull = true;
                    return false;
                }
                out.type = state::v2::Query::UserVar::INT;
                out.isUnsigned = true;
                out.value = encodeUint64LE(value);
                return true;
            }
            case en_column_data_double: {
                double value = 0.0;
                if (!data.Get(value)) {
                    out.type = state::v2::Query::UserVar::STRING;
                    out.isNull = true;
                    return false;
                }
                uint64_t bits = 0;
                std::memcpy(&bits, &value, sizeof(bits));
                out.type = state::v2::Query::UserVar::REAL;
                out.value = encodeUint64LE(bits);
                return true;
            }
            case en_column_data_decimal: {
                std::string value;
                if (!data.Get(value)) {
                    out.type = state::v2::Query::UserVar::STRING;
                    out.isNull = true;
                    return false;
                }
                out.type = state::v2::Query::UserVar::STRING;
                out.value = std::move(value);
                return true;
            }
            case en_column_data_string: {
                std::string value;
                if (!data.Get(value)) {
                    out.type = state::v2::Query::UserVar::STRING;
                    out.isNull = true;
                    return false;
                }
                out.type = state::v2::Query::UserVar::STRING;
                out.value = std::move(value);
                return true;
            }
            default:
                out.type = state::v2::Query::UserVar::STRING;
                out.isNull = true;
                return false;
        }
    }

    std::string outParamUserVarName(size_t index) {
        return "__ultraverse_out_" + std::to_string(index + 1);
    }

    std::string buildCallStatement(
        const ProcCall &procCall,
        const ultraverse::state::v2::ProcMatcher &procMatcher,
        std::vector<state::v2::Query::UserVar> *inoutVars = nullptr
    ) {
        std::stringstream sstream;
        sstream << "CALL " << procCall.procName() << "(";

        const auto &params = procMatcher.parameters();
        for (size_t i = 0; i < params.size(); i++) {
            const auto &param = params[i];
            const auto direction = procMatcher.parameterDirection(i);
            if (direction == ultraverse::state::v2::ProcMatcher::ParamDirection::OUT ||
                direction == ultraverse::state::v2::ProcMatcher::ParamDirection::INOUT) {
                const auto varName = outParamUserVarName(i);
                if (inoutVars != nullptr &&
                    direction == ultraverse::state::v2::ProcMatcher::ParamDirection::INOUT) {
                    const auto it = procCall.args().find(param);
                    state::v2::Query::UserVar userVar;
                    userVar.name = varName;
                    if (it == procCall.args().end()) {
                        userVar.type = state::v2::Query::UserVar::STRING;
                        userVar.isNull = true;
                    } else {
                        stateDataToUserVar(it->second, userVar);
                    }
                    inoutVars->push_back(std::move(userVar));
                }

                sstream << "@" << varName;
                if (i + 1 < params.size()) {
                    sstream << ", ";
                }
                continue;
            }

            const auto it = procCall.args().find(param);
            if (it == procCall.args().end()) {
                _logger->warn("procedure hint missing arg {} for {}", param, procCall.procName());
                sstream << "NULL";
            } else {
                sstream << formatStateDataLiteral(it->second);
            }

            if (i + 1 < params.size()) {
                sstream << ", ";
            }
        }

        sstream << ")";
        return sstream.str();
    }

    std::shared_ptr<ProcCall> prepareProcedureCall(const std::vector<StateItem> &writeSet) {
        using nlohmann::json;

        auto callIdData = findProcedureHintValue(writeSet, "callid");
        auto procNameData = findProcedureHintValue(writeSet, "procname");
        auto argsData = findProcedureHintValue(writeSet, "args");
        auto varsData = findProcedureHintValue(writeSet, "vars");

        if (!callIdData.has_value() || !procNameData.has_value() ||
            !argsData.has_value() || !varsData.has_value()) {
            _logger->error("procedure hint row is missing required columns");
            return nullptr;
        }

        uint64_t callId = 0;
        if (!extractUint64(*callIdData, callId)) {
            _logger->error("procedure hint callid is invalid");
            return nullptr;
        }

        std::string procName;
        if (!extractString(*procNameData, procName)) {
            _logger->error("procedure hint procname is invalid");
            return nullptr;
        }

        std::string argsPayload;
        if (argsData->Type() != en_column_data_null && !extractString(*argsData, argsPayload)) {
            _logger->error("procedure hint args is invalid");
            return nullptr;
        }

        std::string varsPayload;
        if (varsData->Type() != en_column_data_null && !extractString(*varsData, varsPayload)) {
            _logger->error("procedure hint vars is invalid");
            return nullptr;
        }

        auto argsJson = parseJsonObject(argsPayload, "args");
        if (!argsJson.has_value()) {
            return nullptr;
        }
        auto varsJson = parseJsonObject(varsPayload, "vars");
        if (!varsJson.has_value()) {
            return nullptr;
        }

        auto procCall = std::make_shared<ProcCall>();
        procCall->setCallId(callId);
        procCall->setProcName(procName);
        procCall->setArgs(jsonObjectToStateMap(*argsJson));
        procCall->setVars(jsonObjectToStateMap(*varsJson));

        json callInfo = json::object();
        callInfo["callid"] = callId;
        callInfo["procname"] = procName;
        callInfo["args"] = *argsJson;
        callInfo["vars"] = *varsJson;
        procCall->setCallInfo(callInfo.dump());

        return procCall;
    }
    
    /**
     * returns procedure definition for given name
     */
    std::shared_ptr<state::v2::ProcMatcher> procedureDefinition(const std::string &name) {
        std::lock_guard<std::mutex> lock(_procDefMutex);
        
        const auto it = _procedureDefinitions.find(name);
        
        if (it != _procedureDefinitions.end()) {
            return it->second;
        }
        
        _logger->info("definitions for {} not found. loading from procdef/{}.sql", name, name);
        
        // read entire lines from file
        std::ifstream fstream("procdef/" + name + ".sql");
        
        if (!fstream.is_open()) {
            _logger->error("procdef/{}.sql not found", name);
            return nullptr;
        }
        
        std::string procdef((std::istreambuf_iterator<char>(fstream)), std::istreambuf_iterator<char>());
        auto matcher = std::make_shared<state::v2::ProcMatcher>(procdef);
        
        _procedureDefinitions[name] = matcher;
        
        return matcher;
    }
    
    std::vector<std::string> buildKeyColumnList(std::string expression) {
        return utility::flattenKeyColumnGroups(utility::parseKeyColumnGroups(expression));
    }

private:
    void requestStop() {
        _terminateRequested.store(true, std::memory_order_release);
        _txnQueueCv.notify_all();
    }

    static constexpr size_t kMaxPendingTransactions = 128;

    LoggerPtr _logger;
    std::unique_ptr<TaskExecutor> _taskExecutor;

    std::string _binlogIndexPath;
    std::string _stateLogName;
    
    std::string _checkpointPath;
    bool _discardCheckpoint = false;
    
    int _threadNum = 1;
    bool _oneshotMode = false;
    std::string _procedureLogPath;
    
    int _gid = 0;
    bool _printTransactions = false;
    bool _printQueries = false;
    
    std::thread _writerThread;
    std::mutex _txnQueueMutex;
    std::condition_variable _txnQueueCv;
    std::mutex _binlogMutex;
    
    std::unique_ptr<mariadb::BinaryLogSequentialReader> _binlogReader;
    std::unique_ptr<state::v2::StateLogWriter> _stateLogWriter;

    std::unique_ptr<state::v2::ProcLogReader> _procLogReader;
    std::mutex _procLogMutex;
    
    std::queue<std::shared_ptr<std::promise<
        std::shared_ptr<state::v2::Transaction>>
    >> _pendingTransactions;

    std::unordered_map<uint64_t, std::shared_ptr<mariadb::TableMapEvent>> _tableMap;
    std::unordered_map<std::string, state::StateHash> _stateHashMap;
    
    
    std::unordered_map<std::string, std::shared_ptr<state::v2::ProcMatcher>> _procedureDefinitions;
    std::mutex _procDefMutex;
    
    std::mutex _txnMutex;
    
    std::vector<std::string> _keyColumns;
    std::vector<std::vector<std::string>> _keyColumnGroups;

    std::atomic<bool> _stopRequested{false};
    std::atomic<bool> _terminateRequested{false};

    bool _warnedMissingRowQuery = false;
    bool _warnedMissingTableMap = false;
};

int main(int argc, char **argv) {
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    pthread_sigmask(SIG_BLOCK, &signals, nullptr);

    StateLogWriterApp application;
    std::thread signalThread([&application, signals]() mutable {
        int sig = 0;
        if (sigwait(&signals, &sig) == 0) {
            application.requestStopFromSignal();
        }
    });
    signalThread.detach();

    return application.exec(argc, argv);
}
