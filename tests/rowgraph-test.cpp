#include <chrono>
#include <set>
#include <string>
#include <unordered_set>

#include <catch2/catch_test_macros.hpp>

#include "../src/mariadb/state/new/RangeComparisonMethod.hpp"
#include "../src/mariadb/state/new/graph/RowGraph.hpp"
#include "state_test_helpers.hpp"

using namespace ultraverse::state::v2;
using namespace ultraverse::state::v2::test_helpers;

TEST_CASE("RowGraph builds dependencies and entrypoints") {
    NoopRelationshipResolver resolver;
    RowGraph graph({"users.id"}, resolver);

    auto txn1 = makeTxn(1, "test", {}, {makeEq("users.id", 1)});
    auto txn2 = makeTxn(2, "test", {makeEq("users.id", 1)}, {});
    auto txn3 = makeTxn(3, "test", {}, {makeEq("users.id", 1)});
    auto txn4 = makeTxn(4, "test", {makeEq("users.id", 2)}, {});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);
    auto n3 = graph.addNode(txn3);
    auto n4 = graph.addNode(txn4);

    REQUIRE(waitUntilAllReady(graph, {n1, n2, n3, n4}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(4) != entryGids.end());
    REQUIRE(entryGids.find(2) == entryGids.end());
    REQUIRE(entryGids.find(3) == entryGids.end());

    graph.nodeFor(n1)->finalized = true;
    graph.nodeFor(n4)->finalized = true;

    entryGids = entrypointGids(graph);
    REQUIRE(entryGids.size() == 1);
    REQUIRE(entryGids.find(2) != entryGids.end());

    graph.nodeFor(n2)->finalized = true;

    entryGids = entrypointGids(graph);
    REQUIRE(entryGids.size() == 1);
    REQUIRE(entryGids.find(3) != entryGids.end());
}

TEST_CASE("RowGraph range comparison method affects dependencies") {
    NoopRelationshipResolver resolver;

    {
        RowGraph graph({"users.id"}, resolver);
        graph.setRangeComparisonMethod(RangeComparisonMethod::EQ_ONLY);

        auto txn1 = makeTxn(1, "test", {}, {makeBetween("users.id", 1, 10)});
        auto txn2 = makeTxn(2, "test", {makeEq("users.id", 5)}, {});

        auto n1 = graph.addNode(txn1);
        auto n2 = graph.addNode(txn2);

        REQUIRE(waitUntilAllReady(graph, {n1, n2}, std::chrono::milliseconds(5000)));

        auto entryGids = entrypointGids(graph);
        REQUIRE(entryGids.find(1) != entryGids.end());
        REQUIRE(entryGids.find(2) != entryGids.end());
    }

    {
        RowGraph graph({"users.id"}, resolver);
        graph.setRangeComparisonMethod(RangeComparisonMethod::INTERSECT);

        auto txn1 = makeTxn(1, "test", {}, {makeBetween("users.id", 1, 10)});
        auto txn2 = makeTxn(2, "test", {makeEq("users.id", 5)}, {});

        auto n1 = graph.addNode(txn1);
        auto n2 = graph.addNode(txn2);

        REQUIRE(waitUntilAllReady(graph, {n1, n2}, std::chrono::milliseconds(5000)));

        auto entryGids = entrypointGids(graph);
        REQUIRE(entryGids.find(1) != entryGids.end());
        REQUIRE(entryGids.find(2) == entryGids.end());
    }
}

TEST_CASE("RowGraph entrypoints are deterministic under parallel build") {
    NoopRelationshipResolver resolver;

    for (int i = 0; i < 100; i++) {
        RowGraph graph({"users.id"}, resolver);
        graph.setRangeComparisonMethod(RangeComparisonMethod::INTERSECT);

        auto txn1 = makeTxn(1, "test", {}, {makeBetween("users.id", 1, 10)});
        auto txn2 = makeTxn(2, "test", {makeEq("users.id", 5)}, {});

        auto n1 = graph.addNode(txn1);
        auto n2 = graph.addNode(txn2);

        REQUIRE(waitUntilAllReady(graph, {n1, n2}, std::chrono::milliseconds(5000)));

        auto entryGids = entrypointGids(graph);
        REQUIRE(entryGids.find(1) != entryGids.end());
        REQUIRE(entryGids.find(2) == entryGids.end());
    }
}

TEST_CASE("RowGraph serializes when key columns are missing") {
    NoopRelationshipResolver resolver;
    RowGraph graph({"users.id"}, resolver);

    auto txn1 = makeTxn(1, "test", {}, {makeEq("orders.id", 1)});
    auto txn2 = makeTxn(2, "test", {}, {makeEq("users.id", 1)});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);

    REQUIRE(waitUntilAllReady(graph, {n1, n2}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(2) == entryGids.end());
}

TEST_CASE("RowGraph resolves foreign key dependencies") {
    MockedRelationshipResolver resolver;
    resolver.addForeignKey("posts.author_id", "users.id");
    RowGraph graph({"users.id"}, resolver);

    auto txn1 = makeTxn(1, "test", {}, {makeEq("users.id", 1)});
    auto txn2 = makeTxn(2, "test", {makeEq("posts.author_id", 1)}, {});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);

    REQUIRE(waitUntilAllReady(graph, {n1, n2}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(2) == entryGids.end());
}

TEST_CASE("RowGraph resolves row aliases to key columns") {
    MockedRelationshipResolver resolver;
    resolver.addRowAlias(makeEqStr("users.handle", "alice"), makeEq("users.id", 1));
    RowGraph graph({"users.id"}, resolver);

    auto txn1 = makeTxn(1, "test", {}, {makeEq("users.id", 1)});
    auto txn2 = makeTxn(2, "test", {makeEqStr("users.handle", "alice")}, {});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);

    REQUIRE(waitUntilAllReady(graph, {n1, n2}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(2) == entryGids.end());
}

TEST_CASE("RowGraph uses key-set intersection for multi-table groups") {
    NoopRelationshipResolver resolver;
    std::set<std::string> keyColumns{"flight.f_id", "customer.c_id"};
    std::vector<std::vector<std::string>> keyGroups{{"flight.f_id", "customer.c_id"}};
    RowGraph graph(keyColumns, resolver, keyGroups);

    auto txn1 = makeTxn(1, "test", {}, {makeEq("flight.f_id", 1)});
    auto txn2 = makeTxn(2, "test", {}, {makeEq("customer.c_id", 2)});
    auto txn3 = makeTxn(3, "test", {}, {makeEq("flight.f_id", 1), makeEq("customer.c_id", 2)});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);
    auto n3 = graph.addNode(txn3);

    REQUIRE(waitUntilAllReady(graph, {n1, n2, n3}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(2) != entryGids.end());
    REQUIRE(entryGids.find(3) == entryGids.end());
}

TEST_CASE("RowGraph does not wildcard missing columns in multi-table groups") {
    MockedRelationshipResolver resolver;
    resolver.addForeignKey("reservation.f_id", "flight.f_id");
    resolver.addForeignKey("reservation.c_id", "customer.c_id");

    std::set<std::string> keyColumns{"flight.f_id", "customer.c_id"};
    std::vector<std::vector<std::string>> keyGroups{{"flight.f_id", "customer.c_id"}};
    RowGraph graph(keyColumns, resolver, keyGroups);

    auto txnFlight = makeTxn(1, "test", {}, {makeEq("flight.f_id", 1)});
    auto txnCustomer = makeTxn(2, "test", {}, {makeEq("customer.c_id", 2)});
    auto txnReservation = makeTxn(3, "test", {makeEq("reservation.c_id", 2)}, {});

    auto n1 = graph.addNode(txnFlight);
    auto n2 = graph.addNode(txnCustomer);
    auto n3 = graph.addNode(txnReservation);

    REQUIRE(waitUntilAllReady(graph, {n1, n2, n3}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(2) != entryGids.end());
    REQUIRE(entryGids.find(3) == entryGids.end());

    graph.nodeFor(n2)->finalized = true;
    entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(3) != entryGids.end());
}

TEST_CASE("RowGraph limits table wildcard to touched table in multi-table groups") {
    NoopRelationshipResolver resolver;
    std::set<std::string> keyColumns{"flight.f_id", "customer.c_id"};
    std::vector<std::vector<std::string>> keyGroups{{"flight.f_id", "customer.c_id"}};
    RowGraph graph(keyColumns, resolver, keyGroups);

    auto txnFlight = makeTxn(1, "test", {}, {makeEq("flight.f_id", 1)});
    auto txnCustomer = makeTxn(2, "test", {}, {makeEq("customer.c_id", 2)});
    auto txnFlightOnly = makeTxn(3, "test", {makeEq("flight.name", 1)}, {});

    auto n1 = graph.addNode(txnFlight);
    auto n2 = graph.addNode(txnCustomer);
    auto n3 = graph.addNode(txnFlightOnly);

    REQUIRE(waitUntilAllReady(graph, {n1, n2, n3}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(2) != entryGids.end());
    REQUIRE(entryGids.find(3) == entryGids.end());

    graph.nodeFor(n1)->finalized = true;
    entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(3) != entryGids.end());
}

TEST_CASE("RowGraph resolves column alias through foreign key chain") {
    MockedRelationshipResolver resolver;
    resolver.addColumnAlias("orders.user_id_str", "orders.user_id");
    resolver.addForeignKey("orders.user_id", "users.id");
    RowGraph graph({"users.id"}, resolver);

    auto txn1 = makeTxn(1, "test", {}, {makeEq("users.id", 42)});
    auto txn2 = makeTxn(2, "test", {makeEq("orders.user_id_str", 42)}, {});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);

    REQUIRE(waitUntilAllReady(graph, {n1, n2}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(2) == entryGids.end());
}

TEST_CASE("RowGraph resolves row alias through foreign key chain") {
    MockedRelationshipResolver resolver;
    resolver.addRowAlias(makeEqStr("orders.user_id_str", "000042"), makeEq("orders.user_id", 42));
    resolver.addForeignKey("orders.user_id", "users.id");
    RowGraph graph({"users.id"}, resolver);

    auto txn1 = makeTxn(1, "test", {}, {makeEq("users.id", 42)});
    auto txn2 = makeTxn(2, "test", {makeEqStr("orders.user_id_str", "000042")}, {});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);

    REQUIRE(waitUntilAllReady(graph, {n1, n2}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(2) == entryGids.end());
}

TEST_CASE("RowGraph applies wildcard for keyless table access") {
    NoopRelationshipResolver resolver;
    RowGraph graph({"users.id"}, resolver);

    auto txn1 = makeTxn(1, "test", {}, {makeEq("users.name", 1)});
    auto txn2 = makeTxn(2, "test", {makeEq("users.id", 1)}, {});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);

    REQUIRE(waitUntilAllReady(graph, {n1, n2}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(2) == entryGids.end());
}

TEST_CASE("RowGraph treats multi-dimensional keys as conjunction (paper spec)") {
    NoopRelationshipResolver resolver;
    RowGraph graph({"orders.user_id", "orders.item_id"}, resolver, {{"orders.user_id", "orders.item_id"}});

    auto txn1 = makeTxn(1, "test", {}, {makeEq("orders.user_id", 1), makeEq("orders.item_id", 10)});
    auto txn2 = makeTxn(2, "test", {makeEq("orders.user_id", 1), makeEq("orders.item_id", 11)}, {});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);

    REQUIRE(waitUntilAllReady(graph, {n1, n2}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(2) != entryGids.end());
}

TEST_CASE("RowGraph separates dependencies by key column") {
    NoopRelationshipResolver resolver;
    RowGraph graph({"users.id", "users.group_id"}, resolver);

    auto txn1 = makeTxn(1, "test", {}, {makeEq("users.id", 1)});
    auto txn2 = makeTxn(2, "test", {}, {makeEq("users.group_id", 7)});
    auto txn3 = makeTxn(3, "test", {makeEq("users.id", 1)}, {});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);
    auto n3 = graph.addNode(txn3);

    REQUIRE(waitUntilAllReady(graph, {n1, n2, n3}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(2) != entryGids.end());
    REQUIRE(entryGids.find(3) == entryGids.end());

    graph.nodeFor(n1)->finalized = true;

    entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) == entryGids.end());
    REQUIRE(entryGids.find(2) != entryGids.end());
    REQUIRE(entryGids.find(3) != entryGids.end());
}

TEST_CASE("RowGraph intersects ranges for dependencies") {
    NoopRelationshipResolver resolver;
    RowGraph graph({"users.id"}, resolver);
    graph.setRangeComparisonMethod(RangeComparisonMethod::INTERSECT);

    auto txn1 = makeTxn(1, "test", {}, {makeBetween("users.id", 1, 10)});
    auto txn2 = makeTxn(2, "test", {makeBetween("users.id", 5, 15)}, {});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);

    REQUIRE(waitUntilAllReady(graph, {n1, n2}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(2) == entryGids.end());
}

TEST_CASE("RowGraph treats disjoint ranges as independent") {
    NoopRelationshipResolver resolver;
    RowGraph graph({"users.id"}, resolver);
    graph.setRangeComparisonMethod(RangeComparisonMethod::INTERSECT);

    auto txn1 = makeTxn(1, "test", {}, {makeBetween("users.id", 1, 10)});
    auto txn2 = makeTxn(2, "test", {makeBetween("users.id", 20, 30)}, {});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);

    REQUIRE(waitUntilAllReady(graph, {n1, n2}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(2) != entryGids.end());
}

TEST_CASE("RowGraph GC clears nodeMap entries for finalized nodes") {
    NoopRelationshipResolver resolver;
    RowGraph graph({"users.id"}, resolver);

    auto txn1 = makeTxn(1, "test", {}, {makeEq("users.id", 1)});
    auto txn2 = makeTxn(2, "test", {makeEq("users.id", 1)}, {});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);

    REQUIRE(waitUntilAllReady(graph, {n1, n2}, std::chrono::milliseconds(5000)));
    REQUIRE(graph.debugTotalNodeMapSize() > 0);

    graph.nodeFor(n1)->finalized = true;
    graph.nodeFor(n1)->transaction.reset();
    graph.nodeFor(n2)->finalized = true;
    graph.nodeFor(n2)->transaction.reset();

    graph.gc();
    REQUIRE(graph.debugTotalNodeMapSize() == 0);
}

TEST_CASE("RowGraph GC handles dense dependencies and retains live ordering", "[rowgraph][gc]") {
    NoopRelationshipResolver resolver;
    RowGraph graph({"users.id"}, resolver);
    constexpr int count = 1500;
    std::vector<RowGraphId> ids;
    for (int i = 0; i < count; ++i) {
        ids.push_back(graph.addNode(makeTxn(i + 1, "test", {}, {})));
    }
    REQUIRE(waitUntilAllReady(graph, ids, std::chrono::milliseconds(5000)));
    // Dense wildcard-like dependency fanout exposed superlinear GC in the
    // native market workload. Duplicate dependencies must be harmless too.
    for (int i = 0; i < count; ++i) {
        for (int j = i + 1; j < count; ++j) {
            graph.addEdge(ids[i], ids[j]);
            graph.addEdge(ids[i], ids[j]);
        }
    }
    for (int i = 0; i < count - 2; ++i) {
        auto node = graph.nodeFor(ids[i]);
        node->finalized = true;
        std::atomic_store(&node->transaction, std::shared_ptr<Transaction>{});
    }
    const auto start = std::chrono::steady_clock::now();
    graph.gc();
    REQUIRE(std::chrono::steady_clock::now() - start < std::chrono::seconds(10));
    auto entries = entrypointGids(graph);
    REQUIRE(entries == std::unordered_set<uint64_t>{count - 1});
    auto penultimate = graph.nodeFor(ids[count - 2]);
    penultimate->finalized = true;
    std::atomic_store(&penultimate->transaction, std::shared_ptr<Transaction>{});
    graph.gc();
    REQUIRE(entrypointGids(graph) == std::unordered_set<uint64_t>{count});
}

TEST_CASE("RowGraph entrypoints scale with thousands of nodes") {
    NoopRelationshipResolver resolver;
    RowGraph graph({"users.id"}, resolver);

    const int kNodes = 4000;
    std::vector<RowGraphId> ids;
    ids.reserve(kNodes);

    for (int i = 0; i < kNodes; i++) {
        const ultraverse::state::v2::gid_t gid = static_cast<ultraverse::state::v2::gid_t>(i + 1);
        if (i % 2 == 0) {
            auto txn = makeTxn(gid, "test", {}, {makeEq("users.id", 1)});
            ids.push_back(graph.addNode(txn));
        } else {
            auto txn = makeTxn(gid, "test", {makeEq("users.id", 1)}, {});
            ids.push_back(graph.addNode(txn));
        }
    }

    REQUIRE(waitUntilAllReady(graph, ids, std::chrono::milliseconds(10000)));

    auto start = std::chrono::steady_clock::now();
    auto entryGids = entrypointGids(graph);
    auto elapsed = std::chrono::steady_clock::now() - start;

    REQUIRE(entryGids.size() == 1);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(elapsed < std::chrono::milliseconds(2000));
}

TEST_CASE("RowGraph serializes AUTO_INCREMENT writes per table while preserving unrelated parallelism", "[rowgraph][auto_increment]") {
    NoopRelationshipResolver resolver;
    RowGraph graph(
        {"items.id", "orders.order_id"},
        resolver,
        {},
        {"orders.order_id", "refunds.refund_id"}
    );

    auto txn1 = makeTxn(1, "test", {}, {makeEq("items.id", 1), makeEq("orders.order_id", 1)});
    auto txn2 = makeTxn(2, "test", {}, {makeEq("items.id", 2), makeEq("orders.order_id", 2)});
    auto txn3 = makeTxn(3, "test", {}, {makeEq("items.id", 3)});

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);
    auto n3 = graph.addNode(txn3);

    REQUIRE(waitUntilAllReady(graph, {n1, n2, n3}, std::chrono::milliseconds(5000)));

    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids.find(1) != entryGids.end());
    REQUIRE(entryGids.find(3) != entryGids.end());
    REQUIRE(entryGids.find(2) == entryGids.end());

    auto node1 = graph.nodeFor(n1);
    node1->finalized = true;
    std::atomic_store(&node1->transaction, std::shared_ptr<Transaction>{});

    auto node3 = graph.nodeFor(n3);
    node3->finalized = true;
    std::atomic_store(&node3->transaction, std::shared_ptr<Transaction>{});

    graph.gc();

    entryGids = entrypointGids(graph);
    REQUIRE(entryGids == std::unordered_set<uint64_t>{2});

    auto node2 = graph.nodeFor(n2);
    node2->finalized = true;
    std::atomic_store(&node2->transaction, std::shared_ptr<Transaction>{});
    graph.gc();

    auto txn4 = makeTxn(4, "test", {}, {makeEq("items.id", 1), makeEq("orders.order_id", 3)});
    auto n4 = graph.addNode(txn4);
    REQUIRE(waitUntilAllReady(graph, {n4}, std::chrono::milliseconds(5000)));
    REQUIRE(entrypointGids(graph) == std::unordered_set<uint64_t>{4});

    auto node4 = graph.nodeFor(n4);
    node4->finalized = true;
    std::atomic_store(&node4->transaction, std::shared_ptr<Transaction>{});
    graph.gc();

    // Non-key AUTO_INCREMENT columns (tracked via writeColumns) must also serialize per table.
    auto txn5 = makeTxn(5, "test", {}, {makeEq("items.id", 10)});
    txn5->queries().front()->writeColumns().insert("refunds.refund_id");
    auto txn6 = makeTxn(6, "test", {}, {makeEq("items.id", 11)});
    txn6->queries().front()->writeColumns().insert("refunds.refund_id");

    auto n5 = graph.addNode(txn5);
    auto n6 = graph.addNode(txn6);
    REQUIRE(waitUntilAllReady(graph, {n5, n6}, std::chrono::milliseconds(5000)));

    entryGids = entrypointGids(graph);
    REQUIRE(entryGids == std::unordered_set<uint64_t>{5});
}

TEST_CASE("RowGraph preserves parallelism for aliased-table writes and read-only unkeyed tables", "[rowgraph][parallel]") {
    MockedRelationshipResolver resolver;
    resolver.addColumnAlias("basket_line.household_id", "member_tier.household_id");
    resolver.addColumnAlias("basket_line.basket_id", "basket_total.basket_id");
    RowGraph graph({"member_tier.household_id", "basket_total.basket_id"}, resolver);

    // Two independent households reading static unkeyed `products` and writing aliased `basket_line`
    auto txn1 = makeTxn(
        1, "test",
        {makeEq("products.product_id", 100)},
        {makeEq("basket_line.household_id", 10), makeEq("basket_line.basket_id", 1001), makeEq("basket_line.unit_price", 500)}
    );
    auto txn2 = makeTxn(
        2, "test",
        {makeEq("products.product_id", 100)},
        {makeEq("basket_line.household_id", 20), makeEq("basket_line.basket_id", 1002), makeEq("basket_line.unit_price", 500)}
    );
    // UPDATE on aliased `basket_line` for household 10 (key in readSet, non-key in writeSet) -> depends on txn1, independent of txn2
    auto txn3 = makeTxn(
        3, "test",
        {makeEq("basket_line.basket_id", 1001), makeEq("basket_line.household_id", 10)},
        {makeEq("basket_line.coupon_disc", 50)}
    );

    auto n1 = graph.addNode(txn1);
    auto n2 = graph.addNode(txn2);
    auto n3 = graph.addNode(txn3);

    REQUIRE(waitUntilAllReady(graph, {n1, n2, n3}, std::chrono::milliseconds(5000)));

    // txn1 and txn2 MUST BOTH be entrypoints in parallel! txn3 waits for txn1 only.
    auto entryGids = entrypointGids(graph);
    REQUIRE(entryGids == std::unordered_set<uint64_t>{1, 2});

    // Ready queue O(1) dequeue + finalizeNode check
    auto e1 = graph.entrypoint(0);
    auto e2 = graph.entrypoint(1);
    REQUIRE(e1 != nullptr);
    REQUIRE(e2 != nullptr);
    REQUIRE(graph.entrypoint(2) == nullptr);
    REQUIRE_FALSE(graph.isFinalized());

    graph.finalizeNode(n1);
    auto e3 = graph.entrypoint(0);
    REQUIRE(e3 == n3);
    graph.finalizeNode(n2);
    graph.finalizeNode(n3);
    REQUIRE(graph.isFinalized());
}
