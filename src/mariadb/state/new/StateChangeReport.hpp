//
// Created by cheesekun on 8/27/23.
//

#ifndef ULTRAVERSE_STATECHANGEREPORT_HPP
#define ULTRAVERSE_STATECHANGEREPORT_HPP

#include <string>
#include <set>

#include "StateChangePlan.hpp"

namespace ultraverse::state::v2 {
    class StateChangeReport {
    public:
        enum OperationType {
            MAKE_CLUSTER,
            PREPARE,
            PREPARE_COMMON,
            PREPARE_UNIQUE,
            PREPARE_AUTO,
            EXECUTE,
        };
        
        static std::string operationTypeToString(OperationType operationType);
        
        explicit StateChangeReport(OperationType operationType, StateChangePlan &plan);
        
        void setDBName(const std::string &dbName);
        void setIntermediateDBName(const std::string &intermediateDBName);
        
        void setReplayGidCount(size_t replayGidCount);
        void setTotalCount(size_t totalCount);
        void setSelectionCounts(const std::map<std::string, size_t> &counts);
        void setExecutedCounts(size_t replay, size_t preReplay = 0);
        
        void setReplaceQuery(const std::string &replaceQuery);
        
        void setSQLLoadTime(double sqlLoadTime);
        void setPrepareUniqueTime(double prepareUniqueTime);
        void setOverlapWallTime(double overlapWallTime);
        void setExecutionTime(double executionTime);
        
        void bench_setRollbackGids(const std::set<gid_t> &rollbackGids);
        void bench_setTotalQueryCount(size_t totalQueryCount);
        void bench_setReplayQueryCount(size_t replayQueryCount);
        
        std::string writeToJSON();
        void writeToJSON(const std::string &outputPath);
    private:
        OperationType _operationType;
        
        std::string _dbName;
        std::string _intermediateDBName;
        
        /* PREPARE */
        std::vector<gid_t> _rollbackGids;
        std::string _replaceQuery;
        
        size_t _replayGidCount = 0;
        size_t _totalCount = 0;
        std::map<std::string, size_t> _selectionCounts;
        size_t _executedGidCount = 0;
        size_t _preReplayGidCount = 0;
        
        /* PREPARE_AUTO */
        size_t _totalQueryCount = 0;
        size_t _replayQueryCount = 0;
        
        /* PREPARE / EXECUTE */
        
        /* EXECUTE */
        
        /* COMMON */
        double _sqlLoadTime;
        double _prepareUniqueTime = 0.0;
        double _overlapWallTime = 0.0;
        double _executionTime;
        
        int _threadNum;
    };
}

#endif //ULTRAVERSE_STATECHANGEREPORT_HPP
