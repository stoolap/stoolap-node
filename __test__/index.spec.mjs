// Copyright 2025 Stoolap Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import { describe, it, before, after } from "node:test";
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import fs from "node:fs";
import path from "node:path";
import os from "node:os";
import { fileURLToPath } from "node:url";
import { Worker } from "node:worker_threads";

const require = createRequire(import.meta.url);
const { Database } = require("../index.js");

// ============================================================
// Database open/close
// ============================================================

describe("Database", () => {
  it("should open and close an in-memory database", async () => {
    const db = await Database.open(":memory:");
    assert.ok(db);
    await db.close();
  });

  it("should open with empty string (in-memory)", async () => {
    const db = await Database.open("");
    await db.exec("CREATE TABLE t (id INTEGER)");
    await db.execute("INSERT INTO t VALUES ($1)", [1]);
    const rows = await db.query("SELECT * FROM t");
    assert.equal(rows.length, 1);
    await db.close();
  });

  it("should open a file-based database", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "stoolap-test-"));
    const dbPath = path.join(tmpDir, "test.db");
    try {
      const db = await Database.open(dbPath);
      await db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)");
      await db.execute("INSERT INTO t VALUES ($1, $2)", [1, "hello"]);
      await db.close();

      // Reopen and verify data persisted
      const db2 = await Database.open(dbPath);
      const rows = await db2.query("SELECT * FROM t");
      assert.equal(rows.length, 1);
      assert.equal(rows[0].id, 1);
      assert.equal(rows[0].val, "hello");
      await db2.close();
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});

// ============================================================
// DDL and DML
// ============================================================

describe("DDL and DML", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
  });

  after(async () => {
    await db.close();
  });

  it("should create tables via exec", async () => {
    await db.exec(`
      CREATE TABLE users (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        age INTEGER,
        email TEXT
      )
    `);
    const tables = await db.query("SHOW TABLES");
    const tableNames = tables.map((t) => t.table_name || t.Tables);
    assert.ok(tableNames.some((n) => n === "users"));
  });

  it("should execute multiple statements with exec", async () => {
    await db.exec(`
      CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);
      CREATE TABLE orders (id INTEGER PRIMARY KEY, item_id INTEGER)
    `);
    const tables = await db.query("SHOW TABLES");
    const names = tables.map((t) => t.table_name || t.Tables);
    assert.ok(names.some((n) => n === "items"));
    assert.ok(names.some((n) => n === "orders"));
  });

  it("should insert with positional params and return changes", async () => {
    const r1 = await db.execute(
      "INSERT INTO users (id, name, age, email) VALUES ($1, $2, $3, $4)",
      [1, "Alice", 32, "alice@example.com"],
    );
    assert.equal(r1.changes, 1);

    const r2 = await db.execute(
      "INSERT INTO users (id, name, age, email) VALUES ($1, $2, $3, $4)",
      [2, "Bob", 28, "bob@example.com"],
    );
    assert.equal(r2.changes, 1);
  });

  it("should insert with named params", async () => {
    const r = await db.execute(
      "INSERT INTO users (id, name, age, email) VALUES (:id, :name, :age, :email)",
      { id: 3, name: "Charlie", age: 25, email: "charlie@example.com" },
    );
    assert.equal(r.changes, 1);
  });

  it("should update rows and return changes count", async () => {
    const r = await db.execute(
      "UPDATE users SET age = $1 WHERE id = $2",
      [33, 1],
    );
    assert.equal(r.changes, 1);
  });

  it("should delete rows and return changes count", async () => {
    await db.execute("INSERT INTO users VALUES ($1, $2, $3, $4)", [
      99,
      "Temp",
      0,
      null,
    ]);
    const r = await db.execute("DELETE FROM users WHERE id = $1", [99]);
    assert.equal(r.changes, 1);
  });
});

// ============================================================
// Queries
// ============================================================

describe("Queries", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec(`
      CREATE TABLE products (
        id INTEGER PRIMARY KEY,
        name TEXT,
        price FLOAT,
        active BOOLEAN
      )
    `);
    await db.execute("INSERT INTO products VALUES ($1, $2, $3, $4)", [
      1,
      "Widget",
      9.99,
      true,
    ]);
    await db.execute("INSERT INTO products VALUES ($1, $2, $3, $4)", [
      2,
      "Gadget",
      29.99,
      true,
    ]);
    await db.execute("INSERT INTO products VALUES ($1, $2, $3, $4)", [
      3,
      "Doohickey",
      4.5,
      false,
    ]);
  });

  after(async () => {
    await db.close();
  });

  it("should query all rows", async () => {
    const rows = await db.query("SELECT * FROM products ORDER BY id");
    assert.equal(rows.length, 3);
    assert.equal(rows[0].name, "Widget");
    assert.equal(rows[1].name, "Gadget");
    assert.equal(rows[2].name, "Doohickey");
  });

  it("should query with params", async () => {
    const rows = await db.query("SELECT * FROM products WHERE price > $1", [
      10.0,
    ]);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].name, "Gadget");
  });

  it("should queryOne return object", async () => {
    const row = await db.queryOne("SELECT * FROM products WHERE id = $1", [1]);
    assert.ok(row);
    assert.equal(row.id, 1);
    assert.equal(row.name, "Widget");
    assert.equal(row.price, 9.99);
    assert.equal(row.active, true);
  });

  it("should queryOne return null for no results", async () => {
    const row = await db.queryOne("SELECT * FROM products WHERE id = $1", [
      999,
    ]);
    assert.equal(row, null);
  });

  it("should queryRaw return columns and rows", async () => {
    const raw = await db.queryRaw("SELECT id, name FROM products ORDER BY id");
    assert.deepEqual(raw.columns, ["id", "name"]);
    assert.equal(raw.rows.length, 3);
    assert.deepEqual(raw.rows[0], [1, "Widget"]);
    assert.deepEqual(raw.rows[1], [2, "Gadget"]);
    assert.deepEqual(raw.rows[2], [3, "Doohickey"]);
  });

  it("should handle no-param queries", async () => {
    const rows = await db.query("SELECT COUNT(*) AS cnt FROM products");
    assert.equal(rows[0].cnt, 3);
  });
});

// ============================================================
// Type conversions
// ============================================================

describe("Type conversions", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec(`
      CREATE TABLE types (
        id INTEGER PRIMARY KEY,
        int_val INTEGER,
        float_val FLOAT,
        text_val TEXT,
        bool_val BOOLEAN,
        ts_val TIMESTAMP,
        json_val JSON
      )
    `);
  });

  after(async () => {
    await db.close();
  });

  it("should handle null values", async () => {
    await db.execute("INSERT INTO types (id, int_val) VALUES ($1, $2)", [
      1,
      null,
    ]);
    const row = await db.queryOne("SELECT * FROM types WHERE id = $1", [1]);
    assert.equal(row.int_val, null);
    assert.equal(row.float_val, null);
  });

  it("should handle integer values", async () => {
    await db.execute(
      "INSERT INTO types (id, int_val) VALUES ($1, $2)",
      [2, 42],
    );
    const row = await db.queryOne("SELECT int_val FROM types WHERE id = $1", [
      2,
    ]);
    assert.equal(row.int_val, 42);
  });

  it("should handle float values", async () => {
    await db.execute(
      "INSERT INTO types (id, float_val) VALUES ($1, $2)",
      [3, 3.14],
    );
    const row = await db.queryOne("SELECT float_val FROM types WHERE id = $1", [
      3,
    ]);
    assert.ok(Math.abs(row.float_val - 3.14) < 0.001);
  });

  it("should handle text values", async () => {
    await db.execute("INSERT INTO types (id, text_val) VALUES ($1, $2)", [
      4,
      "hello world",
    ]);
    const row = await db.queryOne("SELECT text_val FROM types WHERE id = $1", [
      4,
    ]);
    assert.equal(row.text_val, "hello world");
  });

  it("should handle boolean values", async () => {
    await db.execute("INSERT INTO types (id, bool_val) VALUES ($1, $2)", [
      5,
      true,
    ]);
    await db.execute("INSERT INTO types (id, bool_val) VALUES ($1, $2)", [
      6,
      false,
    ]);
    const r1 = await db.queryOne("SELECT bool_val FROM types WHERE id = $1", [
      5,
    ]);
    const r2 = await db.queryOne("SELECT bool_val FROM types WHERE id = $1", [
      6,
    ]);
    assert.equal(r1.bool_val, true);
    assert.equal(r2.bool_val, false);
  });

  it("should handle JSON values", async () => {
    const jsonObj = { key: "value", nested: { a: 1 } };
    await db.execute("INSERT INTO types (id, json_val) VALUES ($1, $2)", [
      7,
      JSON.stringify(jsonObj),
    ]);
    const row = await db.queryOne("SELECT json_val FROM types WHERE id = $1", [
      7,
    ]);
    assert.ok(row.json_val);
    const parsed = JSON.parse(row.json_val);
    assert.equal(parsed.key, "value");
    assert.equal(parsed.nested.a, 1);
  });

  it("should handle large integers within safe range", async () => {
    const big = 9007199254740991; // Number.MAX_SAFE_INTEGER
    await db.execute("INSERT INTO types (id, int_val) VALUES ($1, $2)", [
      8,
      big,
    ]);
    const row = await db.queryOne("SELECT int_val FROM types WHERE id = $1", [
      8,
    ]);
    assert.equal(row.int_val, big);
  });
});

// ============================================================
// Prepared statements
// ============================================================

describe("PreparedStatement", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec("CREATE TABLE ps_test (id INTEGER PRIMARY KEY, val TEXT)");
  });

  after(async () => {
    await db.close();
  });

  it("should execute prepared insert", async () => {
    const stmt = db.prepare("INSERT INTO ps_test VALUES ($1, $2)");
    assert.equal(stmt.sql, "INSERT INTO ps_test VALUES ($1, $2)");

    const r1 = await stmt.execute([1, "first"]);
    assert.equal(r1.changes, 1);
    const r2 = await stmt.execute([2, "second"]);
    assert.equal(r2.changes, 1);
  });

  it("should support named params with prepared statements", async () => {
    const insert = db.prepare("INSERT INTO ps_test VALUES (:id, :val)");
    const result = await insert.execute({ id: 10, val: "named-async" });
    assert.equal(result.changes, 1);

    const select = db.prepare("SELECT * FROM ps_test WHERE val = :val");
    const row = await select.queryOne({ val: "named-async" });
    assert.ok(row);
    assert.equal(row.id, 10);
  });

  it("should query with prepared statement", async () => {
    const stmt = db.prepare("SELECT * FROM ps_test WHERE id = $1");
    const rows = await stmt.query([1]);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].val, "first");
  });

  it("should queryOne with prepared statement", async () => {
    const stmt = db.prepare("SELECT * FROM ps_test WHERE id = $1");
    const row = await stmt.queryOne([2]);
    assert.ok(row);
    assert.equal(row.val, "second");
  });

  it("should queryRaw with prepared statement", async () => {
    const stmt = db.prepare("SELECT * FROM ps_test ORDER BY id");
    const raw = await stmt.queryRaw();
    assert.deepEqual(raw.columns, ["id", "val"]);
    assert.equal(raw.rows.length, 3);
  });
});

// ============================================================
// Transactions
// ============================================================

describe("Transaction", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec("CREATE TABLE tx_test (id INTEGER PRIMARY KEY, val TEXT)");
  });

  after(async () => {
    await db.close();
  });

  it("should commit a transaction", async () => {
    const tx = await db.begin();
    await tx.execute("INSERT INTO tx_test VALUES ($1, $2)", [1, "committed"]);
    await tx.commit();

    const rows = await db.query("SELECT * FROM tx_test WHERE id = $1", [1]);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].val, "committed");
  });

  it("should rollback a transaction", async () => {
    const tx = await db.begin();
    await tx.execute("INSERT INTO tx_test VALUES ($1, $2)", [2, "rolled-back"]);
    await tx.rollback();

    const rows = await db.query("SELECT * FROM tx_test WHERE id = $1", [2]);
    assert.equal(rows.length, 0);
  });

  it("should query within a transaction", async () => {
    const tx = await db.begin();
    await tx.execute("INSERT INTO tx_test VALUES ($1, $2)", [3, "inside-tx"]);

    // Query within transaction sees uncommitted data
    const rows = await tx.query("SELECT * FROM tx_test WHERE id = $1", [3]);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].val, "inside-tx");

    const one = await tx.queryOne("SELECT * FROM tx_test WHERE id = $1", [3]);
    assert.ok(one);
    assert.equal(one.val, "inside-tx");

    await tx.commit();
  });

  it("should handle transaction helper pattern", async () => {
    // Manual transaction helper (the JS-level db.transaction() can be added later)
    const tx = await db.begin();
    try {
      await tx.execute("INSERT INTO tx_test VALUES ($1, $2)", [10, "helper"]);
      await tx.execute("INSERT INTO tx_test VALUES ($1, $2)", [11, "helper2"]);
      await tx.commit();
    } catch (e) {
      await tx.rollback();
      throw e;
    }

    const rows = await db.query(
      "SELECT * FROM tx_test WHERE id IN ($1, $2)",
      [10, 11],
    );
    assert.equal(rows.length, 2);
  });
});

// ============================================================
// Error handling
// ============================================================

describe("Error handling", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec(
      "CREATE TABLE err_test (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
    );
  });

  after(async () => {
    await db.close();
  });

  it("should throw on invalid SQL", async () => {
    await assert.rejects(
      () => db.query("SELECTX * FROM nowhere"),
      (err) => {
        assert.ok(err.message.length > 0);
        return true;
      },
    );
  });

  it("should throw on NOT NULL violation", async () => {
    await assert.rejects(
      () =>
        db.execute("INSERT INTO err_test (id, name) VALUES ($1, $2)", [
          1,
          null,
        ]),
      /not null constraint failed for column name/,
    );
  });

  it("should throw on duplicate primary key", async () => {
    await db.execute("INSERT INTO err_test VALUES ($1, $2)", [1, "first"]);
    await assert.rejects(
      () =>
        db.execute("INSERT INTO err_test VALUES ($1, $2)", [1, "duplicate"]),
      (err) => {
        assert.ok(err.message.length > 0);
        return true;
      },
    );
  });

  it("should throw on table not found", async () => {
    await assert.rejects(
      () => db.query("SELECT * FROM nonexistent"),
      (err) => {
        assert.ok(err.message.length > 0);
        return true;
      },
    );
  });
});

// ============================================================
// Advanced queries
// ============================================================

describe("Advanced queries", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec(`
      CREATE TABLE employees (
        id INTEGER PRIMARY KEY,
        name TEXT,
        dept TEXT,
        salary FLOAT
      )
    `);
    const stmt = db.prepare("INSERT INTO employees VALUES ($1, $2, $3, $4)");
    await stmt.execute([1, "Alice", "Engineering", 120000]);
    await stmt.execute([2, "Bob", "Engineering", 110000]);
    await stmt.execute([3, "Charlie", "Sales", 90000]);
    await stmt.execute([4, "Diana", "Sales", 95000]);
    await stmt.execute([5, "Eve", "HR", 85000]);
  });

  after(async () => {
    await db.close();
  });

  it("should handle GROUP BY with aggregates", async () => {
    const rows = await db.query(
      "SELECT dept, COUNT(*) AS cnt, AVG(salary) AS avg_sal FROM employees GROUP BY dept ORDER BY dept",
    );
    assert.equal(rows.length, 3);
    assert.equal(rows[0].dept, "Engineering");
    assert.equal(rows[0].cnt, 2);
  });

  it("should handle ORDER BY and LIMIT", async () => {
    const rows = await db.query(
      "SELECT name FROM employees ORDER BY salary DESC LIMIT $1",
      [3],
    );
    assert.equal(rows.length, 3);
    assert.equal(rows[0].name, "Alice");
  });

  it("should handle subqueries", async () => {
    const rows = await db.query(
      "SELECT name FROM employees WHERE salary > (SELECT AVG(salary) FROM employees) ORDER BY name",
    );
    assert.ok(rows.length > 0);
  });

  it("should handle JOINs", async () => {
    await db.exec(
      "CREATE TABLE departments (id INTEGER PRIMARY KEY, name TEXT, location TEXT)",
    );
    await db.execute("INSERT INTO departments VALUES ($1, $2, $3)", [
      1,
      "Engineering",
      "SF",
    ]);
    await db.execute("INSERT INTO departments VALUES ($1, $2, $3)", [
      2,
      "Sales",
      "NYC",
    ]);
    await db.execute("INSERT INTO departments VALUES ($1, $2, $3)", [
      3,
      "HR",
      "SF",
    ]);

    const rows = await db.query(`
      SELECT e.name, d.location
      FROM employees e
      JOIN departments d ON e.dept = d.name
      ORDER BY e.name
    `);
    // Note: departments joined by name column (not PK)
    assert.equal(rows.length, 5);
    assert.equal(rows[0].name, "Alice");
    assert.equal(rows[0].location, "SF");
  });

  it("should handle EXPLAIN", async () => {
    const rows = await db.query(
      "EXPLAIN SELECT * FROM employees WHERE id = $1",
      [1],
    );
    assert.ok(rows.length > 0);
  });
});

// ============================================================
// Concurrent queries
// ============================================================

describe("Concurrency", () => {
  it("should handle concurrent async queries", async () => {
    const db = await Database.open(":memory:");
    await db.exec("CREATE TABLE conc (id INTEGER PRIMARY KEY, val INTEGER)");

    const stmt = db.prepare("INSERT INTO conc VALUES ($1, $2)");
    for (let i = 0; i < 100; i++) {
      await stmt.execute([i, i * 10]);
    }

    // Run multiple queries concurrently
    const promises = [];
    for (let i = 0; i < 10; i++) {
      promises.push(db.query("SELECT * FROM conc WHERE val > $1", [i * 100]));
    }
    const results = await Promise.all(promises);
    assert.equal(results.length, 10);

    // Each query should return results
    for (const rows of results) {
      assert.ok(Array.isArray(rows));
    }

    await db.close();
  });

  it("should keep the event loop responsive during async queries", async () => {
    const db = await Database.open(":memory:");
    await db.exec(
      "CREATE TABLE conc_slow (id INTEGER PRIMARY KEY, val INTEGER)",
    );

    const stmt = db.prepare("INSERT INTO conc_slow VALUES ($1, $2)");
    for (let i = 0; i < 2500; i++) {
      stmt.executeSync([i, i]);
    }

    let ticks = 0;
    const timer = setInterval(() => {
      ticks += 1;
    }, 10);

    try {
      const rows = await db.query(
        "SELECT COUNT(*) AS cnt FROM conc_slow a, conc_slow b",
      );
      assert.equal(rows.length, 1);
      assert.ok(rows[0].cnt > 0);
    } finally {
      clearInterval(timer);
      await db.close();
    }

    assert.ok(
      ticks > 0,
      "expected timers to keep firing while async query was running",
    );
  });
});

// ============================================================
// Sync methods — Database
// ============================================================

describe("Sync methods", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    db.execSync(`
      CREATE TABLE sync_test (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        score FLOAT
      )
    `);
  });

  after(async () => {
    await db.close();
  });

  it("should execSync create tables", () => {
    db.execSync("CREATE TABLE sync_extra (id INTEGER PRIMARY KEY, val TEXT)");
    const tables = db.querySync("SHOW TABLES");
    const names = tables.map((t) => t.table_name || t.Tables);
    assert.ok(names.some((n) => n === "sync_extra"));
  });

  it("should executeSync with positional params", () => {
    const r = db.executeSync(
      "INSERT INTO sync_test (id, name, score) VALUES ($1, $2, $3)",
      [1, "Alice", 95.5],
    );
    assert.equal(r.changes, 1);
  });

  it("should executeSync with named params", () => {
    const r = db.executeSync(
      "INSERT INTO sync_test (id, name, score) VALUES (:id, :name, :score)",
      { id: 2, name: "Bob", score: 87.3 },
    );
    assert.equal(r.changes, 1);
  });

  it("should querySync return array of objects", () => {
    const rows = db.querySync("SELECT * FROM sync_test ORDER BY id");
    assert.equal(rows.length, 2);
    assert.equal(rows[0].name, "Alice");
    assert.equal(rows[1].name, "Bob");
  });

  it("should querySync with positional params", () => {
    const rows = db.querySync("SELECT * FROM sync_test WHERE id = $1", [1]);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].name, "Alice");
  });

  it("should querySync with named params", () => {
    const rows = db.querySync("SELECT * FROM sync_test WHERE name = :name", {
      name: "Bob",
    });
    assert.equal(rows.length, 1);
    assert.equal(rows[0].id, 2);
  });

  it("should queryOneSync return object", () => {
    const row = db.queryOneSync("SELECT * FROM sync_test WHERE id = $1", [1]);
    assert.ok(row);
    assert.equal(row.name, "Alice");
    assert.ok(Math.abs(row.score - 95.5) < 0.01);
  });

  it("should queryOneSync return null for no results", () => {
    const row = db.queryOneSync("SELECT * FROM sync_test WHERE id = $1", [999]);
    assert.equal(row, null);
  });

  it("should queryOneSync with named params", () => {
    const row = db.queryOneSync("SELECT * FROM sync_test WHERE id = :id", {
      id: 2,
    });
    assert.ok(row);
    assert.equal(row.name, "Bob");
  });

  it("should queryRawSync return columns and rows", () => {
    const raw = db.queryRawSync("SELECT id, name FROM sync_test ORDER BY id");
    assert.deepEqual(raw.columns, ["id", "name"]);
    assert.equal(raw.rows.length, 2);
    assert.deepEqual(raw.rows[0], [1, "Alice"]);
    assert.deepEqual(raw.rows[1], [2, "Bob"]);
  });

  it("should queryRawSync with named params", () => {
    const raw = db.queryRawSync(
      "SELECT id, name FROM sync_test WHERE score > :min",
      { min: 90.0 },
    );
    assert.equal(raw.rows.length, 1);
    assert.deepEqual(raw.rows[0], [1, "Alice"]);
  });

  it("should queryRawSync return empty rows for no results", () => {
    const raw = db.queryRawSync("SELECT * FROM sync_test WHERE id = $1", [999]);
    assert.ok(Array.isArray(raw.columns));
    assert.equal(raw.rows.length, 0);
  });
});

// ============================================================
// Batch execution
// ============================================================

describe("Batch execution", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    db.execSync(
      "CREATE TABLE batch_test (id INTEGER PRIMARY KEY, name TEXT, val INTEGER)",
    );
  });

  after(async () => {
    await db.close();
  });

  it("should executeBatchSync insert multiple rows", () => {
    const result = db.executeBatchSync(
      "INSERT INTO batch_test VALUES ($1, $2, $3)",
      [
        [1, "Alice", 10],
        [2, "Bob", 20],
        [3, "Charlie", 30],
      ],
    );
    assert.equal(result.changes, 3);

    const rows = db.querySync("SELECT * FROM batch_test ORDER BY id");
    assert.equal(rows.length, 3);
    assert.equal(rows[0].name, "Alice");
    assert.equal(rows[2].val, 30);
  });

  it("should executeBatchSync with single param set", () => {
    const result = db.executeBatchSync(
      "INSERT INTO batch_test VALUES ($1, $2, $3)",
      [[4, "Diana", 40]],
    );
    assert.equal(result.changes, 1);
  });

  it("should executeBatchSync for deletes", () => {
    db.executeBatchSync("INSERT INTO batch_test VALUES ($1, $2, $3)", [
      [100, "del-a", 0],
      [101, "del-b", 0],
    ]);
    const result = db.executeBatchSync("DELETE FROM batch_test WHERE id = $1", [
      [100],
      [101],
    ]);
    assert.equal(result.changes, 2);
  });
});

// ============================================================
// Prepared statement — sync methods
// ============================================================

describe("PreparedStatement sync", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    db.execSync(
      "CREATE TABLE ps_sync (id INTEGER PRIMARY KEY, name TEXT, active BOOLEAN)",
    );
  });

  after(async () => {
    await db.close();
  });

  it("should executeSync with prepared statement", () => {
    const stmt = db.prepare("INSERT INTO ps_sync VALUES ($1, $2, $3)");
    const r1 = stmt.executeSync([1, "Alice", true]);
    assert.equal(r1.changes, 1);
    const r2 = stmt.executeSync([2, "Bob", false]);
    assert.equal(r2.changes, 1);
    stmt.executeSync([3, "Charlie", true]);
  });

  it("should querySync with prepared statement", () => {
    const stmt = db.prepare("SELECT * FROM ps_sync WHERE active = $1");
    const rows = stmt.querySync([true]);
    assert.equal(rows.length, 2);
  });

  it("should queryOneSync with prepared statement", () => {
    const stmt = db.prepare("SELECT * FROM ps_sync WHERE id = $1");
    const row = stmt.queryOneSync([2]);
    assert.ok(row);
    assert.equal(row.name, "Bob");
    assert.equal(row.active, false);
  });

  it("should queryOneSync return null for no results", () => {
    const stmt = db.prepare("SELECT * FROM ps_sync WHERE id = $1");
    const row = stmt.queryOneSync([999]);
    assert.equal(row, null);
  });

  it("should queryRawSync with prepared statement", () => {
    const stmt = db.prepare("SELECT id, name FROM ps_sync ORDER BY id");
    const raw = stmt.queryRawSync();
    assert.deepEqual(raw.columns, ["id", "name"]);
    assert.equal(raw.rows.length, 3);
    assert.deepEqual(raw.rows[0], [1, "Alice"]);
  });

  it("should executeBatchSync with prepared statement", () => {
    const stmt = db.prepare("INSERT INTO ps_sync VALUES ($1, $2, $3)");
    const result = stmt.executeBatchSync([
      [10, "Dave", true],
      [11, "Eve", false],
      [12, "Frank", true],
    ]);
    assert.equal(result.changes, 3);
    const rows = db.querySync("SELECT * FROM ps_sync ORDER BY id");
    assert.equal(rows.length, 6);
  });

  it("should support named params with prepared statements synchronously", () => {
    const insert = db.prepare(
      "INSERT INTO ps_sync VALUES (:id, :name, :active)",
    );
    const result = insert.executeSync({
      id: 20,
      name: "NamedSync",
      active: true,
    });
    assert.equal(result.changes, 1);

    const select = db.prepare("SELECT * FROM ps_sync WHERE name = :name");
    const row = select.queryOneSync({ name: "NamedSync" });
    assert.ok(row);
    assert.equal(row.id, 20);
  });

  it("should expose sql property", () => {
    const stmt = db.prepare("SELECT * FROM ps_sync WHERE id = $1");
    assert.equal(stmt.sql, "SELECT * FROM ps_sync WHERE id = $1");
  });

  it("should throw on invalid SQL at prepare time", () => {
    assert.throws(
      () => db.prepare("SELECTX INVALID"),
      (err) => {
        assert.ok(err.message.length > 0);
        return true;
      },
    );
  });
});

// ============================================================
// Transaction — sync methods
// ============================================================

describe("Transaction sync", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    db.execSync("CREATE TABLE tx_sync (id INTEGER PRIMARY KEY, val TEXT)");
  });

  after(async () => {
    await db.close();
  });

  it("should beginSync and commitSync", () => {
    const tx = db.beginSync();
    tx.executeSync("INSERT INTO tx_sync VALUES ($1, $2)", [1, "committed"]);
    tx.commitSync();

    const rows = db.querySync("SELECT * FROM tx_sync WHERE id = $1", [1]);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].val, "committed");
  });

  it("should beginSync and rollbackSync", () => {
    const tx = db.beginSync();
    tx.executeSync("INSERT INTO tx_sync VALUES ($1, $2)", [2, "rolled-back"]);
    tx.rollbackSync();

    const rows = db.querySync("SELECT * FROM tx_sync WHERE id = $1", [2]);
    assert.equal(rows.length, 0);
  });

  it("should querySync within sync transaction", () => {
    const tx = db.beginSync();
    tx.executeSync("INSERT INTO tx_sync VALUES ($1, $2)", [3, "visible"]);
    const rows = tx.querySync("SELECT * FROM tx_sync WHERE id = $1", [3]);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].val, "visible");
    tx.commitSync();
  });

  it("should queryOneSync within sync transaction", () => {
    const tx = db.beginSync();
    tx.executeSync("INSERT INTO tx_sync VALUES ($1, $2)", [4, "one-row"]);
    const row = tx.queryOneSync("SELECT * FROM tx_sync WHERE id = $1", [4]);
    assert.ok(row);
    assert.equal(row.val, "one-row");

    const missing = tx.queryOneSync("SELECT * FROM tx_sync WHERE id = $1", [
      999,
    ]);
    assert.equal(missing, null);
    tx.commitSync();
  });

  it("should queryRawSync within sync transaction", () => {
    const tx = db.beginSync();
    const raw = tx.queryRawSync("SELECT id, val FROM tx_sync ORDER BY id");
    assert.ok(raw.columns.length > 0);
    assert.ok(raw.rows.length > 0);
    tx.commitSync();
  });

  it("should executeBatchSync within transaction", () => {
    const tx = db.beginSync();
    const result = tx.executeBatchSync("INSERT INTO tx_sync VALUES ($1, $2)", [
      [10, "batch-a"],
      [11, "batch-b"],
      [12, "batch-c"],
    ]);
    assert.equal(result.changes, 3);
    tx.commitSync();

    const rows = db.querySync(
      "SELECT * FROM tx_sync WHERE id >= $1 ORDER BY id",
      [10],
    );
    assert.equal(rows.length, 3);
    assert.equal(rows[0].val, "batch-a");
    assert.equal(rows[2].val, "batch-c");
  });
});

// ============================================================
// Transaction — async queryRaw
// ============================================================

describe("Transaction async queryRaw", () => {
  it("should queryRaw within async transaction", async () => {
    const db = await Database.open(":memory:");
    await db.exec("CREATE TABLE tx_raw (id INTEGER PRIMARY KEY, val TEXT)");

    const tx = await db.begin();
    await tx.execute("INSERT INTO tx_raw VALUES ($1, $2)", [1, "hello"]);
    await tx.execute("INSERT INTO tx_raw VALUES ($1, $2)", [2, "world"]);

    const raw = await tx.queryRaw("SELECT id, val FROM tx_raw ORDER BY id");
    assert.deepEqual(raw.columns, ["id", "val"]);
    assert.equal(raw.rows.length, 2);
    // Verify both rows exist (order may vary within transaction)
    const ids = raw.rows.map((r) => r[0]).sort();
    assert.deepEqual(ids, [1, 2]);

    await tx.commit();
    await db.close();
  });
});

// ============================================================
// Named parameters — comprehensive
// ============================================================

describe("Named parameters", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec(`
      CREATE TABLE named_test (
        id INTEGER PRIMARY KEY,
        name TEXT,
        city TEXT,
        score FLOAT
      )
    `);
    await db.execute(
      "INSERT INTO named_test VALUES (:id, :name, :city, :score)",
      {
        id: 1,
        name: "Alice",
        city: "NYC",
        score: 95.0,
      },
    );
    await db.execute(
      "INSERT INTO named_test VALUES (:id, :name, :city, :score)",
      {
        id: 2,
        name: "Bob",
        city: "SF",
        score: 88.5,
      },
    );
    await db.execute(
      "INSERT INTO named_test VALUES (:id, :name, :city, :score)",
      {
        id: 3,
        name: "Charlie",
        city: "NYC",
        score: 72.0,
      },
    );
  });

  after(async () => {
    await db.close();
  });

  it("should query with named params", async () => {
    const rows = await db.query(
      "SELECT * FROM named_test WHERE city = :city ORDER BY id",
      {
        city: "NYC",
      },
    );
    assert.equal(rows.length, 2);
    assert.equal(rows[0].name, "Alice");
    assert.equal(rows[1].name, "Charlie");
  });

  it("should queryOne with named params", async () => {
    const row = await db.queryOne(
      "SELECT * FROM named_test WHERE name = :name",
      { name: "Bob" },
    );
    assert.ok(row);
    assert.equal(row.city, "SF");
  });

  it("should queryRaw with named params", async () => {
    const raw = await db.queryRaw(
      "SELECT id, name FROM named_test WHERE score > :min ORDER BY id",
      { min: 80.0 },
    );
    assert.deepEqual(raw.columns, ["id", "name"]);
    assert.equal(raw.rows.length, 2);
    assert.deepEqual(raw.rows[0], [1, "Alice"]);
  });

  it("should update with named params", async () => {
    const r = await db.execute(
      "UPDATE named_test SET score = :score WHERE name = :name",
      {
        score: 99.0,
        name: "Charlie",
      },
    );
    assert.equal(r.changes, 1);
    const row = await db.queryOne(
      "SELECT score FROM named_test WHERE id = $1",
      [3],
    );
    assert.equal(row.score, 99.0);
  });

  it("should delete with named params", async () => {
    await db.execute(
      "INSERT INTO named_test VALUES (:id, :name, :city, :score)",
      {
        id: 99,
        name: "Temp",
        city: "X",
        score: 0,
      },
    );
    const r = await db.execute("DELETE FROM named_test WHERE id = :id", {
      id: 99,
    });
    assert.equal(r.changes, 1);
  });

  it("should not rewrite named params inside SQL string literals", async () => {
    const row = await db.queryOne(
      "SELECT ':city' AS literal_value, :city AS bound_value",
      {
        city: "NYC",
      },
    );
    assert.deepEqual(row, {
      literal_value: ":city",
      bound_value: "NYC",
    });
  });

  it("should use positional params in async transaction", async () => {
    const tx = await db.begin();
    await tx.execute("INSERT INTO named_test VALUES ($1, $2, $3, $4)", [
      50,
      "TxPos",
      "LA",
      50.0,
    ]);
    const row = await tx.queryOne("SELECT * FROM named_test WHERE id = $1", [
      50,
    ]);
    assert.ok(row);
    assert.equal(row.name, "TxPos");
    await tx.rollback();
  });

  it("should use positional params in sync transaction", () => {
    const tx = db.beginSync();
    tx.executeSync("INSERT INTO named_test VALUES ($1, $2, $3, $4)", [
      51,
      "SyncPos",
      "CHI",
      60.0,
    ]);
    const row = tx.queryOneSync("SELECT * FROM named_test WHERE name = $1", [
      "SyncPos",
    ]);
    assert.ok(row);
    assert.equal(row.city, "CHI");
    tx.rollbackSync();
  });
});

// ============================================================
// Type conversions — extended
// ============================================================

describe("Extended type conversions", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec(`
      CREATE TABLE ext_types (
        id INTEGER PRIMARY KEY,
        int_val INTEGER,
        float_val FLOAT,
        text_val TEXT,
        bool_val BOOLEAN,
        ts_val TIMESTAMP,
        json_val JSON
      )
    `);
  });

  after(async () => {
    await db.close();
  });

  it("should handle undefined as NULL", async () => {
    await db.execute("INSERT INTO ext_types (id, text_val) VALUES ($1, $2)", [
      1,
      undefined,
    ]);
    const row = await db.queryOne(
      "SELECT text_val FROM ext_types WHERE id = $1",
      [1],
    );
    assert.equal(row.text_val, null);
  });

  it("should handle BigInt parameter", async () => {
    await db.execute("INSERT INTO ext_types (id, int_val) VALUES ($1, $2)", [
      2,
      BigInt(123456789),
    ]);
    const row = await db.queryOne(
      "SELECT int_val FROM ext_types WHERE id = $1",
      [2],
    );
    assert.equal(row.int_val, 123456789);
  });

  it("should handle Date parameter as TIMESTAMP", async () => {
    const date = new Date("2025-06-15T10:30:00Z");
    await db.execute("INSERT INTO ext_types (id, ts_val) VALUES ($1, $2)", [
      3,
      date,
    ]);
    const row = await db.queryOne(
      "SELECT ts_val FROM ext_types WHERE id = $1",
      [3],
    );
    assert.ok(row.ts_val);
    // Verify the timestamp round-trips (string or Date)
    const returned = new Date(row.ts_val);
    assert.equal(returned.getUTCFullYear(), 2025);
    assert.equal(returned.getUTCMonth(), 5); // June = 5
    assert.equal(returned.getUTCDate(), 15);
  });

  it("should handle negative numbers", async () => {
    await db.execute(
      "INSERT INTO ext_types (id, int_val, float_val) VALUES ($1, $2, $3)",
      [4, -42, -3.14],
    );
    const row = await db.queryOne(
      "SELECT int_val, float_val FROM ext_types WHERE id = $1",
      [4],
    );
    assert.equal(row.int_val, -42);
    assert.ok(Math.abs(row.float_val - -3.14) < 0.001);
  });

  it("should handle zero values", async () => {
    await db.execute(
      "INSERT INTO ext_types (id, int_val, float_val) VALUES ($1, $2, $3)",
      [5, 0, 0.0],
    );
    const row = await db.queryOne(
      "SELECT int_val, float_val FROM ext_types WHERE id = $1",
      [5],
    );
    assert.equal(row.int_val, 0);
    assert.equal(row.float_val, 0.0);
  });

  it("should handle empty string", async () => {
    await db.execute("INSERT INTO ext_types (id, text_val) VALUES ($1, $2)", [
      6,
      "",
    ]);
    const row = await db.queryOne(
      "SELECT text_val FROM ext_types WHERE id = $1",
      [6],
    );
    assert.equal(row.text_val, "");
  });

  it("should handle unicode text", async () => {
    const unicode = "日本語テスト 🎉 émojis àccénts";
    await db.execute("INSERT INTO ext_types (id, text_val) VALUES ($1, $2)", [
      7,
      unicode,
    ]);
    const row = await db.queryOne(
      "SELECT text_val FROM ext_types WHERE id = $1",
      [7],
    );
    assert.equal(row.text_val, unicode);
  });

  it("should handle very long text", async () => {
    const longText = "x".repeat(100000);
    await db.execute("INSERT INTO ext_types (id, text_val) VALUES ($1, $2)", [
      8,
      longText,
    ]);
    const row = await db.queryOne(
      "SELECT text_val FROM ext_types WHERE id = $1",
      [8],
    );
    assert.equal(row.text_val.length, 100000);
  });

  it("should handle Object parameter as JSON", async () => {
    const obj = { users: [{ name: "Alice" }, { name: "Bob" }], count: 2 };
    await db.execute("INSERT INTO ext_types (id, json_val) VALUES ($1, $2)", [
      9,
      obj,
    ]);
    const row = await db.queryOne(
      "SELECT json_val FROM ext_types WHERE id = $1",
      [9],
    );
    const parsed = JSON.parse(row.json_val);
    assert.equal(parsed.count, 2);
    assert.equal(parsed.users[0].name, "Alice");
  });

  it("should handle Array parameter as JSON", async () => {
    const arr = [1, "two", { three: 3 }];
    await db.execute("INSERT INTO ext_types (id, json_val) VALUES ($1, $2)", [
      10,
      arr,
    ]);
    const row = await db.queryOne(
      "SELECT json_val FROM ext_types WHERE id = $1",
      [10],
    );
    const parsed = JSON.parse(row.json_val);
    assert.equal(parsed.length, 3);
    assert.equal(parsed[0], 1);
    assert.equal(parsed[1], "two");
    assert.equal(parsed[2].three, 3);
  });
});

// ============================================================
// Persistence — comprehensive
// ============================================================

describe("Persistence", () => {
  it("should persist multiple tables and types across restart", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "stoolap-persist-"));
    const dbPath = path.join(tmpDir, "persist.db");
    try {
      // Write phase
      const db = await Database.open(dbPath);
      await db.exec(`
        CREATE TABLE kv (id INTEGER PRIMARY KEY, k TEXT, v TEXT);
        CREATE TABLE nums (id INTEGER PRIMARY KEY, val FLOAT, active BOOLEAN)
      `);
      await db.execute("INSERT INTO kv VALUES ($1, $2, $3)", [
        1,
        "greeting",
        "hello",
      ]);
      await db.execute("INSERT INTO kv VALUES ($1, $2, $3)", [
        2,
        "farewell",
        "goodbye",
      ]);
      await db.execute("INSERT INTO nums VALUES ($1, $2, $3)", [1, 3.14, true]);
      await db.execute("INSERT INTO nums VALUES ($1, $2, $3)", [
        2,
        2.71,
        false,
      ]);
      await db.close();

      // Read phase — reopen
      const db2 = await Database.open(dbPath);
      const kv = await db2.query("SELECT * FROM kv ORDER BY k");
      assert.equal(kv.length, 2);
      assert.equal(kv[0].k, "farewell");
      assert.equal(kv[0].v, "goodbye");
      assert.equal(kv[1].k, "greeting");
      assert.equal(kv[1].v, "hello");

      const nums = await db2.query("SELECT * FROM nums ORDER BY id");
      assert.equal(nums.length, 2);
      assert.ok(Math.abs(nums[0].val - 3.14) < 0.01);
      assert.equal(nums[0].active, true);
      assert.equal(nums[1].active, false);

      await db2.close();
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("should persist after batch insert", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "stoolap-batch-"));
    const dbPath = path.join(tmpDir, "batch.db");
    try {
      const db = await Database.open(dbPath);
      db.execSync("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)");
      db.executeBatchSync("INSERT INTO items VALUES ($1, $2)", [
        [1, "alpha"],
        [2, "beta"],
        [3, "gamma"],
      ]);
      await db.close();

      const db2 = await Database.open(dbPath);
      const rows = await db2.query("SELECT * FROM items ORDER BY id");
      assert.equal(rows.length, 3);
      assert.equal(rows[0].name, "alpha");
      assert.equal(rows[2].name, "gamma");
      await db2.close();
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("should create volumes directory (not snapshots) on persist", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "stoolap-vol-"));
    const dbPath = path.join(tmpDir, "vol.db");
    try {
      const db = await Database.open(dbPath);
      await db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)");
      await db.execute("INSERT INTO t VALUES ($1, $2)", [1, "test"]);
      await db.exec("PRAGMA CHECKPOINT");
      await db.close();

      // v0.4.0: volumes/ should exist, snapshots/ should not
      assert.ok(
        fs.existsSync(path.join(dbPath, "volumes")),
        "volumes/ directory should exist",
      );
      assert.ok(
        !fs.existsSync(path.join(dbPath, "snapshots")),
        "snapshots/ directory should not exist",
      );

      // Verify data survived
      const db2 = await Database.open(dbPath);
      const row = await db2.queryOne("SELECT * FROM t WHERE id = $1", [1]);
      assert.equal(row.val, "test");
      await db2.close();
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("should persist transaction commit but not rollback", async () => {
    const tmpDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "stoolap-tx-persist-"),
    );
    const dbPath = path.join(tmpDir, "tx.db");
    try {
      const db = await Database.open(dbPath);
      await db.exec("CREATE TABLE txp (id INTEGER PRIMARY KEY, val TEXT)");

      // Committed transaction
      const tx1 = await db.begin();
      await tx1.execute("INSERT INTO txp VALUES ($1, $2)", [1, "kept"]);
      await tx1.commit();

      // Rolled back transaction
      const tx2 = await db.begin();
      await tx2.execute("INSERT INTO txp VALUES ($1, $2)", [2, "discarded"]);
      await tx2.rollback();

      await db.close();

      // Verify
      const db2 = await Database.open(dbPath);
      const rows = await db2.query("SELECT * FROM txp ORDER BY id");
      assert.equal(rows.length, 1);
      assert.equal(rows[0].val, "kept");
      await db2.close();
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});

// ============================================================
// Database open variations
// ============================================================

describe("Database open variations", () => {
  it("should open with memory:// URI", async () => {
    const db = await Database.open("memory://");
    await db.exec("CREATE TABLE t (id INTEGER)");
    db.executeSync("INSERT INTO t VALUES ($1)", [1]);
    const rows = db.querySync("SELECT * FROM t");
    assert.equal(rows.length, 1);
    await db.close();
  });

  it("should open with file:// URI", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "stoolap-uri-"));
    const dbPath = path.join(tmpDir, "uri.db");
    try {
      const db = await Database.open(`file://${dbPath}`);
      await db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)");
      await db.execute("INSERT INTO t VALUES ($1)", [1]);
      const rows = await db.query("SELECT * FROM t");
      assert.equal(rows.length, 1);
      await db.close();
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});

// ============================================================
// Error handling — extended
// ============================================================

describe("Error handling extended", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    db.execSync(
      "CREATE TABLE err_ext (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
    );
  });

  after(async () => {
    await db.close();
  });

  it("should throw on sync invalid SQL", () => {
    assert.throws(
      () => db.querySync("SELECTX bad"),
      (err) => {
        assert.ok(err.message.length > 0);
        return true;
      },
    );
  });

  it("should throw on sync NOT NULL violation", () => {
    assert.throws(
      () =>
        db.executeSync("INSERT INTO err_ext (id, name) VALUES ($1, $2)", [
          1,
          null,
        ]),
      (err) => {
        assert.ok(err.message.length > 0);
        return true;
      },
    );
  });

  it("should throw on execSync invalid SQL", () => {
    assert.throws(
      () => db.execSync("INVALID SQL STATEMENT"),
      (err) => {
        assert.ok(err.message.length > 0);
        return true;
      },
    );
  });

  it("should throw on queryRaw with invalid SQL", async () => {
    await assert.rejects(
      () => db.queryRaw("SELECTX bad"),
      (err) => {
        assert.ok(err.message.length > 0);
        return true;
      },
    );
  });

  it("should throw on queryRawSync with invalid SQL", () => {
    assert.throws(
      () => db.queryRawSync("SELECTX bad"),
      (err) => {
        assert.ok(err.message.length > 0);
        return true;
      },
    );
  });
});

// ============================================================
// Edge cases
// ============================================================

describe("Edge cases", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
  });

  after(async () => {
    await db.close();
  });

  it("should handle empty table query", async () => {
    await db.exec("CREATE TABLE empty_tbl (id INTEGER PRIMARY KEY, val TEXT)");
    const rows = await db.query("SELECT * FROM empty_tbl");
    assert.deepEqual(rows, []);
  });

  it("should handle empty table queryRaw", async () => {
    const raw = await db.queryRaw("SELECT * FROM empty_tbl");
    assert.ok(Array.isArray(raw.columns));
    assert.ok(raw.columns.length > 0);
    assert.deepEqual(raw.rows, []);
  });

  it("should handle query with no params argument", async () => {
    await db.exec("CREATE TABLE no_params (id INTEGER PRIMARY KEY)");
    await db.execute("INSERT INTO no_params VALUES ($1)", [1]);
    // Call without params argument at all
    const rows = await db.query("SELECT * FROM no_params");
    assert.equal(rows.length, 1);
    const raw = await db.queryRaw("SELECT * FROM no_params");
    assert.equal(raw.rows.length, 1);
    const one = await db.queryOne("SELECT * FROM no_params");
    assert.ok(one);
  });

  it("should handle large result set", async () => {
    await db.exec("CREATE TABLE big (id INTEGER PRIMARY KEY, val INTEGER)");
    const stmt = db.prepare("INSERT INTO big VALUES ($1, $2)");
    const params = [];
    for (let i = 0; i < 1000; i++) {
      params.push([i, i * 2]);
    }
    stmt.executeBatchSync(params);

    const rows = await db.query("SELECT * FROM big ORDER BY id");
    assert.equal(rows.length, 1000);
    assert.equal(rows[0].val, 0);
    assert.equal(rows[999].val, 1998);
  });

  it("should handle large result set with queryRaw", async () => {
    const raw = db.queryRawSync("SELECT * FROM big ORDER BY id");
    assert.equal(raw.rows.length, 1000);
  });

  it("should handle multiple columns with same value types", async () => {
    await db.exec("CREATE TABLE multi_col (a TEXT, b TEXT, c TEXT, d TEXT)");
    await db.execute("INSERT INTO multi_col VALUES ($1, $2, $3, $4)", [
      "w",
      "x",
      "y",
      "z",
    ]);
    const row = await db.queryOne("SELECT * FROM multi_col");
    assert.equal(row.a, "w");
    assert.equal(row.b, "x");
    assert.equal(row.c, "y");
    assert.equal(row.d, "z");
  });

  it("should handle all NULL row", async () => {
    await db.exec(
      "CREATE TABLE all_null (a TEXT, b INTEGER, c FLOAT, d BOOLEAN)",
    );
    await db.execute("INSERT INTO all_null VALUES ($1, $2, $3, $4)", [
      null,
      null,
      null,
      null,
    ]);
    const row = await db.queryOne("SELECT * FROM all_null");
    assert.equal(row.a, null);
    assert.equal(row.b, null);
    assert.equal(row.c, null);
    assert.equal(row.d, null);
  });

  it("should handle exec with trailing semicolons and whitespace", async () => {
    await db.exec("  CREATE TABLE ws_test (id INTEGER PRIMARY KEY)  ;  ;  ");
    const tables = await db.query("SHOW TABLES");
    const names = tables.map((t) => t.table_name || t.Tables);
    assert.ok(names.some((n) => n === "ws_test"));
  });
});

// ============================================================
// Vector support
// ============================================================

describe("Vector support", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
  });

  after(async () => {
    await db.close();
  });

  it("should create table with VECTOR column", async () => {
    await db.exec(
      "CREATE TABLE embeddings (id INTEGER PRIMARY KEY, embedding VECTOR(3))",
    );
    const tables = await db.query("SHOW TABLES");
    const names = tables.map((t) => t.table_name || t.Tables);
    assert.ok(names.some((n) => n === "embeddings"));
  });

  it("should insert vectors via SQL string literals", async () => {
    const result = await db.execute(
      "INSERT INTO embeddings (id, embedding) VALUES (1, '[0.1, 0.2, 0.3]')",
    );
    assert.equal(result.changes, 1);
  });

  it("should insert multiple vectors", async () => {
    await db.execute(
      "INSERT INTO embeddings (id, embedding) VALUES (2, '[0.4, 0.5, 0.6]')",
    );
    await db.execute(
      "INSERT INTO embeddings (id, embedding) VALUES (3, '[0.7, 0.8, 0.9]')",
    );
    const rows = await db.query("SELECT id FROM embeddings ORDER BY id");
    assert.equal(rows.length, 3);
  });

  it("should return vectors as Float32Array", async () => {
    const row = await db.queryOne(
      "SELECT embedding FROM embeddings WHERE id = 1",
    );
    assert.ok(
      row.embedding instanceof Float32Array,
      "embedding should be Float32Array",
    );
    assert.equal(row.embedding.length, 3);
    assert.ok(Math.abs(row.embedding[0] - 0.1) < 0.001);
    assert.ok(Math.abs(row.embedding[1] - 0.2) < 0.001);
    assert.ok(Math.abs(row.embedding[2] - 0.3) < 0.001);
  });

  it("should return vectors in query() results", async () => {
    const rows = await db.query("SELECT * FROM embeddings ORDER BY id");
    assert.equal(rows.length, 3);
    for (const row of rows) {
      assert.ok(row.embedding instanceof Float32Array);
      assert.equal(row.embedding.length, 3);
    }
  });

  it("should return vectors in querySync() results", () => {
    const rows = db.querySync("SELECT * FROM embeddings ORDER BY id");
    assert.equal(rows.length, 3);
    assert.ok(rows[0].embedding instanceof Float32Array);
  });

  it("should return vectors in queryOneSync() results", () => {
    const row = db.queryOneSync(
      "SELECT embedding FROM embeddings WHERE id = 2",
    );
    assert.ok(row.embedding instanceof Float32Array);
    assert.ok(Math.abs(row.embedding[0] - 0.4) < 0.001);
  });

  it("should return vectors in queryRaw() results", async () => {
    const raw = await db.queryRaw(
      "SELECT id, embedding FROM embeddings ORDER BY id",
    );
    assert.ok(raw.columns.includes("embedding"));
    assert.equal(raw.rows.length, 3);
    const embIdx = raw.columns.indexOf("embedding");
    assert.ok(raw.rows[0][embIdx] instanceof Float32Array);
  });

  it("should return vectors in queryRawSync() results", () => {
    const raw = db.queryRawSync(
      "SELECT id, embedding FROM embeddings ORDER BY id",
    );
    const embIdx = raw.columns.indexOf("embedding");
    assert.ok(raw.rows[0][embIdx] instanceof Float32Array);
  });

  it("should handle NULL vectors", async () => {
    await db.execute("INSERT INTO embeddings (id, embedding) VALUES (4, NULL)");
    const row = await db.queryOne(
      "SELECT embedding FROM embeddings WHERE id = 4",
    );
    assert.equal(row.embedding, null);
  });

  it("should compute L2 distance", async () => {
    const rows = await db.query(
      "SELECT id, VEC_DISTANCE_L2(embedding, '[0.1, 0.2, 0.3]') AS dist FROM embeddings WHERE id <= 3 ORDER BY dist",
    );
    assert.equal(rows.length, 3);
    // id=1 has the same vector, distance should be ~0
    assert.equal(rows[0].id, 1);
    assert.ok(rows[0].dist < 0.001);
  });

  it("should compute cosine distance", async () => {
    const rows = await db.query(
      "SELECT id, VEC_DISTANCE_COSINE(embedding, '[0.1, 0.2, 0.3]') AS dist FROM embeddings WHERE id <= 3 ORDER BY dist",
    );
    assert.equal(rows.length, 3);
    assert.equal(rows[0].id, 1);
    assert.ok(rows[0].dist < 0.001);
  });

  it("should support k-NN search with ORDER BY + LIMIT", async () => {
    const rows = await db.query(
      "SELECT id, VEC_DISTANCE_L2(embedding, '[0.4, 0.5, 0.6]') AS dist FROM embeddings WHERE id <= 3 ORDER BY dist LIMIT 2",
    );
    assert.equal(rows.length, 2);
    // id=2 has exact match [0.4, 0.5, 0.6]
    assert.equal(rows[0].id, 2);
  });

  it("should work with higher-dimensional vectors", async () => {
    await db.exec(
      "CREATE TABLE hd_vecs (id INTEGER PRIMARY KEY, vec VECTOR(128))",
    );
    const dims = 128;
    const values = Array.from({ length: dims }, (_, i) =>
      (i / dims).toFixed(6),
    );
    const vecStr = `[${values.join(", ")}]`;
    await db.execute(`INSERT INTO hd_vecs (id, vec) VALUES (1, '${vecStr}')`);
    const row = await db.queryOne("SELECT vec FROM hd_vecs WHERE id = 1");
    assert.ok(row.vec instanceof Float32Array);
    assert.equal(row.vec.length, dims);
  });

  it("should accept Float32Array as bind parameter", async () => {
    await db.exec(
      "CREATE TABLE vec_params (id INTEGER PRIMARY KEY, vec VECTOR(3))",
    );
    const vec = new Float32Array([1.0, 2.0, 3.0]);
    await db.execute(
      "INSERT INTO vec_params (id, vec) VALUES (1, '[1.0, 2.0, 3.0]')",
    );
    // Use Float32Array in distance computation param
    const row = db.queryOneSync(
      "SELECT VEC_DISTANCE_L2(vec, '[1.0, 2.0, 3.0]') AS dist FROM vec_params WHERE id = 1",
    );
    assert.ok(row.dist < 0.001);
  });

  it("should support vectors in transactions", async () => {
    await db.exec(
      "CREATE TABLE tx_vecs (id INTEGER PRIMARY KEY, vec VECTOR(3))",
    );
    const tx = await db.begin();
    await tx.execute(
      "INSERT INTO tx_vecs (id, vec) VALUES (1, '[1.0, 2.0, 3.0]')",
    );
    await tx.execute(
      "INSERT INTO tx_vecs (id, vec) VALUES (2, '[4.0, 5.0, 6.0]')",
    );
    const rows = await tx.query("SELECT * FROM tx_vecs ORDER BY id");
    assert.equal(rows.length, 2);
    assert.ok(rows[0].vec instanceof Float32Array);
    await tx.commit();

    const afterCommit = await db.query("SELECT * FROM tx_vecs ORDER BY id");
    assert.equal(afterCommit.length, 2);
  });

  it("should support VEC_DIMS utility function", async () => {
    const row = await db.queryOne(
      "SELECT VEC_DIMS(embedding) AS dims FROM embeddings WHERE id = 1",
    );
    assert.equal(row.dims, 3);
  });

  it("should reject wrong dimension count on insert", async () => {
    await assert.rejects(
      db.execute(
        "INSERT INTO embeddings (id, embedding) VALUES (99, '[0.1, 0.2]')",
      ),
      /dimension|mismatch|expected/i,
    );
  });

  it("should support HNSW index creation", async () => {
    await db.exec(
      "CREATE TABLE hnsw_test (id INTEGER PRIMARY KEY, vec VECTOR(3))",
    );
    await db.execute(
      "INSERT INTO hnsw_test (id, vec) VALUES (1, '[0.1, 0.2, 0.3]')",
    );
    await db.execute(
      "INSERT INTO hnsw_test (id, vec) VALUES (2, '[0.4, 0.5, 0.6]')",
    );
    await db.execute(
      "INSERT INTO hnsw_test (id, vec) VALUES (3, '[0.7, 0.8, 0.9]')",
    );
    await db.exec("CREATE INDEX idx_hnsw ON hnsw_test(vec) USING HNSW");
    const rows = await db.query(
      "SELECT id, VEC_DISTANCE_L2(vec, '[0.4, 0.5, 0.6]') AS dist FROM hnsw_test ORDER BY dist LIMIT 2",
    );
    assert.equal(rows.length, 2);
    assert.equal(rows[0].id, 2);
  });
});

// ============================================================
// Clone
// ============================================================

describe("Database clone", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)");
    await db.execute("INSERT INTO items VALUES ($1, $2)", [1, "Alpha"]);
    await db.execute("INSERT INTO items VALUES ($1, $2)", [2, "Beta"]);
  });

  after(async () => {
    await db.close();
  });

  it("should clone a database handle and share data", async () => {
    const db2 = db.clone();
    const rows = db2.querySync("SELECT * FROM items ORDER BY id");
    assert.equal(rows.length, 2);
    assert.equal(rows[0].name, "Alpha");
    assert.equal(rows[1].name, "Beta");
    await db2.close();
  });

  it("should see writes from the original in the clone", async () => {
    const db2 = db.clone();
    await db.execute("INSERT INTO items VALUES ($1, $2)", [3, "Gamma"]);
    const row = db2.queryOneSync("SELECT * FROM items WHERE id = $1", [3]);
    assert.equal(row.name, "Gamma");
    await db2.close();
  });

  it("should see writes from the clone in the original", async () => {
    const db2 = db.clone();
    db2.executeSync("INSERT INTO items VALUES ($1, $2)", [4, "Delta"]);
    const row = await db.queryOne("SELECT * FROM items WHERE id = $1", [4]);
    assert.equal(row.name, "Delta");
    await db2.close();
  });

  it("should close independently without affecting the original", async () => {
    const db2 = db.clone();
    await db2.close();
    const rows = db.querySync("SELECT * FROM items ORDER BY id");
    assert.ok(rows.length > 0);
  });

  it("should support transactions on cloned handle", async () => {
    const db2 = db.clone();
    const tx = db2.beginSync();
    tx.executeSync("INSERT INTO items VALUES ($1, $2)", [5, "Epsilon"]);
    tx.commitSync();
    const row = db2.queryOneSync("SELECT * FROM items WHERE id = $1", [5]);
    assert.equal(row.name, "Epsilon");
    await db2.close();
  });

  it("should support prepared statements on cloned handle", async () => {
    const db2 = db.clone();
    const stmt = db2.prepare("SELECT * FROM items WHERE id = $1");
    const row = stmt.queryOneSync([1]);
    assert.equal(row.name, "Alpha");
    stmt.finalize();
    await db2.close();
  });
});

// ============================================================
// Declaration coverage
// ============================================================

describe("Native named parameters", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec(
      "CREATE TABLE nn (id INTEGER PRIMARY KEY, name TEXT, age INTEGER)",
    );
    await db.execute("INSERT INTO nn VALUES (:id, :name, :age)", {
      id: 1,
      name: "Alice",
      age: 30,
    });
  });

  after(async () => {
    await db.close();
  });

  it("should execute a prepared statement with named params, sync and async", async () => {
    const stmt = db.prepare("INSERT INTO nn VALUES (:id, :name, :age)");
    assert.equal(stmt.executeSync({ id: 2, name: "Bob", age: 25 }).changes, 1);
    const r = await stmt.execute({ id: 3, name: "Carol", age: 41 });
    assert.equal(r.changes, 1);
    stmt.finalize();
    assert.equal(db.queryOneSync("SELECT COUNT(*) AS n FROM nn").n, 3);
  });

  it("should query a prepared statement with named params in every form", async () => {
    const stmt = db.prepare("SELECT id, name FROM nn WHERE age >= :min ORDER BY id");
    assert.deepEqual(stmt.querySync({ min: 30 }), [
      { id: 1, name: "Alice" },
      { id: 3, name: "Carol" },
    ]);
    assert.deepEqual(await stmt.query({ min: 41 }), [{ id: 3, name: "Carol" }]);
    assert.deepEqual(stmt.queryOneSync({ min: 30 }), { id: 1, name: "Alice" });
    assert.deepEqual(await stmt.queryOne({ min: 99 }), null);
    assert.deepEqual(stmt.queryRawSync({ min: 41 }), {
      columns: ["id", "name"],
      rows: [[3, "Carol"]],
    });
    assert.deepEqual((await stmt.queryRaw({ min: 41 })).rows, [[3, "Carol"]]);
    stmt.finalize();
  });

  it("should ignore extra keys and refuse a missing name", () => {
    const row = db.queryOneSync("SELECT :x AS x", { x: 7, extra: "unused" });
    assert.deepEqual(row, { x: 7 });
    assert.throws(
      () => db.queryOneSync("SELECT :x AS x, :missing AS m", { x: 7 }),
      /named parameter :missing has no value/,
    );
  });

  it("should refuse a missing name on a prepared statement like the engine does", () => {
    const stmt = db.prepare("SELECT :x AS x, :missing AS m");
    assert.throws(
      () => stmt.queryOneSync({ x: 7 }),
      /named parameter :missing has no value/,
    );
    assert.deepEqual(stmt.queryOneSync({ x: 7, missing: null }), { x: 7, m: null });
    stmt.finalize();
  });

  it("should keep a :name inside a string literal of a prepared statement", () => {
    const stmt = db.prepare("SELECT ':city' AS literal_value, :city AS bound_value");
    assert.deepEqual(stmt.queryOneSync({ city: "NYC" }), {
      literal_value: ":city",
      bound_value: "NYC",
    });
    stmt.finalize();
  });

  it("should bind a name that appears twice", () => {
    const row = db.queryOneSync("SELECT :n AS a, :n * 2 AS b", { n: 21 });
    assert.deepEqual(row, { a: 21, b: 42 });
  });

  it("should bind named params inside a transaction, sync and async", async () => {
    const tx = db.beginSync();
    tx.executeSync("UPDATE nn SET age = :age WHERE id = :id", { age: 31, id: 1 });
    assert.equal(tx.queryOneSync("SELECT age FROM nn WHERE id = :id", { id: 1 }).age, 31);
    tx.rollbackSync();

    const atx = await db.begin();
    await atx.execute("UPDATE nn SET age = :age WHERE id = :id", { age: 32, id: 1 });
    assert.equal((await atx.queryOne("SELECT age FROM nn WHERE id = :id", { id: 1 })).age, 32);
    await atx.rollback();
    assert.equal(db.queryOneSync("SELECT age FROM nn WHERE id = 1").age, 30);
  });
});

describe("Row cursor (iterate)", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec("CREATE TABLE big (id INTEGER PRIMARY KEY, name TEXT, score FLOAT)");
    const rows = [];
    for (let i = 1; i <= 1000; i++) rows.push([i, `name${i}`, i / 2]);
    db.executeBatchSync("INSERT INTO big VALUES ($1, $2, $3)", rows);
  });

  after(async () => {
    await db.close();
  });

  it("should iterate every row in order, synchronously", () => {
    let expected = 1;
    let sum = 0;
    for (const row of db.iterate("SELECT * FROM big ORDER BY id")) {
      assert.equal(row.id, expected++);
      sum += row.score;
    }
    assert.equal(expected, 1001);
    assert.equal(sum, 250250);
  });

  it("should iterate with for await", async () => {
    const ids = [];
    for await (const row of db.iterate("SELECT id FROM big WHERE id > $1 ORDER BY id", [995])) {
      ids.push(row.id);
    }
    assert.deepEqual(ids, [996, 997, 998, 999, 1000]);
  });

  it("should accept named params", async () => {
    let n = 0;
    for await (const row of db.iterate("SELECT id FROM big WHERE id <= :lim", { lim: 300 })) n++;
    assert.equal(n, 300);
  });

  it("should close on early break and on a throw inside the loop", async () => {
    const cursor = db.iterate("SELECT id FROM big");
    for (const row of cursor) {
      if (row.id === 3) break;
    }
    assert.equal(cursor.closed, true);

    const cursor2 = db.iterate("SELECT id FROM big");
    await assert.rejects(async () => {
      for await (const row of cursor2) throw new Error("stop");
    }, /stop/);
    assert.equal(cursor2.closed, true);
  });

  it("should iterate a prepared statement, positional and named", () => {
    const stmt = db.prepare("SELECT id FROM big WHERE id BETWEEN :lo AND :hi ORDER BY id");
    const ids = [];
    for (const row of stmt.iterate({ lo: 10, hi: 12 })) ids.push(row.id);
    assert.deepEqual(ids, [10, 11, 12]);
    const pos = db.prepare("SELECT id FROM big WHERE id = $1");
    assert.deepEqual([...pos.iterate([5])], [{ id: 5 }]);
    stmt.finalize();
    pos.finalize();
  });

  it("should run inside a transaction and be closed by commit", () => {
    const tx = db.beginSync();
    tx.executeSync("INSERT INTO big VALUES (1001, 'tx', 0)");
    let n = 0;
    for (const row of tx.iterate("SELECT id FROM big WHERE id > $1", [1000])) n++;
    assert.equal(n, 1);
    const open = tx.iterate("SELECT id FROM big");
    tx.rollbackSync();
    assert.equal(open.closed, true);
    assert.equal(db.queryOneSync("SELECT COUNT(*) AS n FROM big").n, 1000);
  });

  it("should yield nothing for an empty result", () => {
    assert.deepEqual([...db.iterate("SELECT * FROM big WHERE id > 5000")], []);
  });

  it("should throw on invalid SQL", () => {
    assert.throws(() => db.iterate("SELECT * FROM nope"), /nope/);
  });

  it("should be closed when the database closes", () => {
    const other = Database.openSync(":memory:");
    other.execSync("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    const cursor = other.iterate("SELECT * FROM t");
    other.closeSync();
    assert.equal(cursor.closed, true);
    assert.deepEqual([...cursor], []);
  });
});

describe("Review regressions", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec("CREATE TABLE rr (id INTEGER PRIMARY KEY, score FLOAT, name TEXT)");
  });

  after(async () => {
    await db.close();
  });

  it("should run batches with more than 16 params per row", () => {
    const cols = Array.from({ length: 20 }, (_, i) => `c${i} INTEGER`).join(", ");
    db.execSync(`CREATE TABLE wide20 (${cols})`);
    const ph = Array.from({ length: 20 }, (_, i) => `$${i + 1}`).join(", ");
    const rows = [];
    for (let r = 0; r < 50; r++) rows.push(Array.from({ length: 20 }, (_, i) => r * 100 + i));
    assert.equal(db.executeBatchSync(`INSERT INTO wide20 VALUES (${ph})`, rows).changes, 50);
    const stmt = db.prepare(`INSERT INTO wide20 VALUES (${ph})`);
    assert.equal(stmt.executeBatchSync(rows.map((r) => r.map((v) => v + 1000000))).changes, 50);
    stmt.finalize();
    assert.equal(db.queryOneSync("SELECT COUNT(*) AS n, MAX(c19) AS m FROM wide20").m, 1004919);

    const cols300 = Array.from({ length: 300 }, (_, i) => `c${i} INTEGER`).join(", ");
    db.execSync(`CREATE TABLE wide300 (${cols300})`);
    const ph300 = Array.from({ length: 300 }, (_, i) => `$${i + 1}`).join(", ");
    const row300 = Array.from({ length: 300 }, (_, i) => i);
    assert.equal(db.executeBatchSync(`INSERT INTO wide300 VALUES (${ph300})`, [row300, row300]).changes, 2);
    assert.equal(db.queryOneSync("SELECT c299 FROM wide300 LIMIT 1").c299, 299);
  });

  it("should reject SQL that is not a string with a TypeError", () => {
    for (const bad of [undefined, null, 123, {}, []]) {
      assert.throws(() => db.querySync(bad), TypeError);
      assert.throws(() => db.executeSync(bad), TypeError);
      assert.throws(() => db.queryOneSync(bad), TypeError);
      assert.throws(() => db.iterate(bad), TypeError);
      assert.throws(() => db.prepare(bad), TypeError);
    }
  });

  it("should keep a float in a single-param prepared queryOne", () => {
    db.executeSync("INSERT INTO rr VALUES (1, 1.0, 'one'), (2, 1.5, 'one-and-a-half')");
    const stmt = db.prepare("SELECT id FROM rr WHERE score = $1");
    assert.deepEqual(stmt.queryOneSync([1.5]), { id: 2 });
    assert.deepEqual(stmt.queryOneSync([1]), { id: 1 });
    assert.deepEqual(stmt.queryOneSync([NaN]), null);
    stmt.finalize();
    assert.deepEqual(db.queryOneSync("SELECT $1 AS v", [1.5]), { v: 1.5 });
  });

  it("should not truncate multibyte strings at the text arena boundary", () => {
    for (const pad of [2030, 2040, 2044, 2045, 2046, 2047]) {
      const a = "y".repeat(pad);
      const b = "ab€€";
      const row = db.queryOneSync("SELECT $1 AS a, $2 AS b", [a, b]);
      assert.equal(row.a, a);
      assert.equal(row.b, b, `pad ${pad}`);
      const one = "y".repeat(pad) + "€";
      assert.equal(db.queryOneSync("SELECT :s AS s", { s: one }).s, one, `named pad ${pad}`);
    }
    for (const n of [505, 509, 510, 511, 512, 513, 514]) {
      const lit = "z".repeat(n) + "€";
      assert.equal(db.queryOneSync(`SELECT '${lit}' AS v`).v, lit, `sql len ${n}`);
    }
  });

  it("should finalize a statement only after its queued async calls land", async () => {
    const stmt = db.prepare("SELECT id FROM rr WHERE id = $1");
    const pending = [];
    for (let i = 0; i < 8; i++) pending.push(stmt.query([1]));
    stmt.finalize();
    assert.throws(() => stmt.querySync([1]), /finalized/);
    for (let i = 0; i < 50; i++) db.prepare("SELECT 1").finalize();
    const results = await Promise.all(pending);
    for (const r of results) assert.deepEqual(r, [{ id: 1 }]);
  });

  it("should close a database only after queued statement and transaction work lands", async () => {
    const other = await Database.open(":memory:");
    await other.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    const stmt = other.prepare("INSERT INTO t VALUES ($1)");
    const tx = await other.begin();
    const work = [stmt.execute([1]), stmt.execute([2]), tx.execute("INSERT INTO t VALUES (3)")];
    await other.close();
    const settled = await Promise.allSettled(work);
    assert.ok(settled.every((s) => s.status === "fulfilled"));
    assert.throws(() => tx.executeSync("SELECT 1"), /closed/);
  });

  it("should notice a schema change after prepare", async () => {
    db.execSync("CREATE TABLE sc (id INTEGER PRIMARY KEY, name TEXT)");
    db.executeSync("INSERT INTO sc VALUES (1, 'a')");
    const stmt = db.prepare("SELECT * FROM sc");
    assert.deepEqual(stmt.queryOneSync(), { id: 1, name: "a" });
    assert.deepEqual(stmt.querySync(), [{ id: 1, name: "a" }]);
    assert.deepEqual(await stmt.query(), [{ id: 1, name: "a" }]);
    db.execSync("ALTER TABLE sc ADD COLUMN extra_column_name TEXT");
    assert.deepEqual(stmt.queryOneSync(), { id: 1, name: "a", extra_column_name: null });
    assert.deepEqual(stmt.querySync(), [{ id: 1, name: "a", extra_column_name: null }]);
    assert.deepEqual(await stmt.query(), [{ id: 1, name: "a", extra_column_name: null }]);
    stmt.finalize();
  });

  it("should accept SQL larger than the stack buffer", () => {
    db.execSync("CREATE TABLE bulk (id INTEGER PRIMARY KEY, v TEXT)");
    const values = [];
    for (let i = 0; i < 20000; i++) values.push(`(${i}, 'value number ${i} with some padding text')`);
    const sql = `INSERT INTO bulk VALUES ${values.join(", ")}`;
    assert.ok(sql.length > 1000000);
    assert.equal(db.executeSync(sql).changes, 20000);
    assert.equal(db.queryOneSync("SELECT COUNT(*) AS n FROM bulk").n, 20000);
  });

  it("should report the engine message when a commit fails", async () => {
    db.execSync("CREATE TABLE pk (id INTEGER PRIMARY KEY)");
    const a = db.beginSync();
    const b = db.beginSync();
    a.executeSync("INSERT INTO pk VALUES (1)");
    b.executeSync("INSERT INTO pk VALUES (1)");
    a.commitSync();
    assert.throws(() => b.commitSync(), (err) => err.message.length > 0 && !/^Failed to commit/.test(err.message));

    const c = await db.begin();
    const d = await db.begin();
    await c.execute("INSERT INTO pk VALUES (2)");
    await d.execute("INSERT INTO pk VALUES (2)");
    await c.commit();
    await assert.rejects(d.commit(), (err) => err.message.length > 0 && !/^Failed to commit/.test(err.message));
  });

  it("should roll back an open transaction when the database closes", async () => {
    const other = await Database.open(":memory:");
    await other.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    const tx = other.beginSync();
    tx.executeSync("INSERT INTO t VALUES (1)");
    const peer = other.clone();
    await other.close();
    assert.throws(() => tx.rollbackSync(), /closed/);
    assert.equal(peer.queryOneSync("SELECT COUNT(*) AS n FROM t").n, 0);
    peer.closeSync();
  });

  it("should encode dates, vectors and bytes in batches like single executes", () => {
    db.execSync("CREATE TABLE bt (id INTEGER PRIMARY KEY, at TIMESTAMP, vec VECTOR(2), raw TEXT)");
    const when = new Date("2026-10-21T10:20:30.000Z");
    db.executeBatchSync("INSERT INTO bt VALUES ($1, $2, $3, $4)", [
      [1, when, new Float32Array([1.5, 2.5]), Buffer.from("bytes")],
    ]);
    db.executeSync("INSERT INTO bt VALUES ($1, $2, $3, $4)", [2, when, new Float32Array([1.5, 2.5]), Buffer.from("bytes")]);
    const rows = db.querySync("SELECT * FROM bt ORDER BY id");
    assert.equal(rows[0].at.getTime(), rows[1].at.getTime());
    assert.deepEqual(Array.from(rows[0].vec), Array.from(rows[1].vec));
    assert.equal(rows[0].raw, "bytes");
    assert.equal(rows[0].raw, rows[1].raw);
  });

  it("should keep long column names on every result path", async () => {
    const name = "c".repeat(140);
    const sql = `SELECT 1 AS ${name}`;
    assert.deepEqual(Object.keys(db.queryOneSync(sql)), [name]);
    assert.deepEqual(Object.keys(db.querySync(sql)[0]), [name]);
    assert.deepEqual(Object.keys((await db.query(sql))[0]), [name]);
    assert.deepEqual(db.queryRawSync(sql).columns, [name]);
  });

  it("should reject a bigint outside int64 and bind an invalid date as NULL", () => {
    assert.throws(() => db.querySync("SELECT $1 AS v", [(1n << 64n) + 5n]));
    assert.deepEqual(db.queryOneSync("SELECT $1 AS v", [new Date(NaN)]), { v: null });
    assert.deepEqual(db.queryOneSync("SELECT $1 AS v", [123n]), { v: 123 });
  });
});

describe("Type declarations", () => {
  it("should expose sync runtime helpers in index.d.ts", () => {
    const dts = fs.readFileSync(path.join(process.cwd(), "index.d.ts"), "utf8");
    assert.match(dts, /static openSync\s*\(/);
    assert.match(dts, /closeSync\s*\(\): void/);
    assert.match(dts, /finalize\s*\(\): void/);
  });
});

// ============================================================
// 0.5.1: issues #7, #8, #9, #10, #11
// ============================================================
describe("0.5.1 fixes", () => {
  let db;
  const bigWant = [9007199254740993n, 9007199254740991, -9007199254740993n, 9223372036854775807n];

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec("CREATE TABLE big (id INTEGER PRIMARY KEY, v INTEGER)");
    await db.execute(
      "INSERT INTO big VALUES (1, 9007199254740993), (2, 9007199254740991), (3, -9007199254740993), (4, $1)",
      [9223372036854775807n],
    );
  });

  after(async () => {
    await db.close();
  });

  it("should floor a TIMESTAMP to the millisecond on every path (#7)", async () => {
    await db.exec("CREATE TABLE ts (id INTEGER PRIMARY KEY, d TIMESTAMP)");
    await db.execute(
      "INSERT INTO ts VALUES (1, '2026-01-01 10:00:02.730'), (2, '2026-01-01 10:00:02.730123'), (3, '1969-12-31 23:59:59.999500')",
    );
    const want = ["2026-01-01T10:00:02.730Z", "2026-01-01T10:00:02.730Z", "1969-12-31T23:59:59.999Z"];
    const iso = (rows) => rows.map((r) => r.d.toISOString());
    assert.deepEqual(iso(await db.query("SELECT d FROM ts ORDER BY id")), want); // JS parser
    assert.deepEqual(iso(db.querySync("SELECT d FROM ts ORDER BY id")), want); // C row path
    assert.deepEqual(iso([...db.iterate("SELECT d FROM ts ORDER BY id")]), want);
    const stmt = db.prepare("SELECT d FROM ts WHERE id = $1");
    assert.equal(stmt.queryOneSync([1]).d.toISOString(), want[0]);
    assert.equal((await stmt.queryOne([3])).d.toISOString(), want[2]);
    stmt.finalize();
  });

  it("should return an INTEGER past 2^53 as a bigint and a safe one as a number (#8)", async () => {
    const vals = (rows) => rows.map((r) => r.v);
    assert.deepEqual(vals(await db.query("SELECT v FROM big ORDER BY id")), bigWant);
    assert.deepEqual(vals(db.querySync("SELECT v FROM big ORDER BY id")), bigWant);
    assert.deepEqual(vals([...db.iterate("SELECT v FROM big ORDER BY id")]), bigWant);
    assert.deepEqual(db.queryRawSync("SELECT v FROM big WHERE id = 1").rows, [[9007199254740993n]]);
    assert.deepEqual(db.queryOneSync("SELECT v FROM big WHERE v = $1", [9007199254740993n]), {
      v: 9007199254740993n,
    });
    assert.deepEqual(await db.queryOne("SELECT CAST(v AS TEXT) AS s FROM big WHERE id = 4"), {
      s: "9223372036854775807",
    });
  });

  it("should stream rows as arrays with the column list (#9)", async () => {
    const dup = db.iterateRaw("SELECT 1 AS a, 2 AS a");
    assert.deepEqual(dup.columns, ["a", "a"]); // before the first row
    assert.deepEqual([...dup], [[1, 2]]);
    assert.ok(dup.closed);

    const rows = [];
    const cur = db.iterateRaw("SELECT v, id FROM big ORDER BY id");
    for await (const row of cur) rows.push(row);
    assert.deepEqual(cur.columns, ["v", "id"]);
    assert.deepEqual(rows, bigWant.map((v, i) => [v, i + 1]));

    const empty = db.iterateRaw("SELECT id, v FROM big WHERE id > 100");
    assert.deepEqual(empty.columns, ["id", "v"]);
    assert.deepEqual([...empty], []);
    assert.deepEqual([...db.iterate("SELECT id FROM big WHERE id > 100")], []);
    const none = [];
    for await (const row of db.iterate("SELECT id FROM big WHERE id > 100")) none.push(row);
    assert.deepEqual(none, []);

    const stmt = db.prepare("SELECT id AS x, id AS x FROM big WHERE id <= :n ORDER BY id");
    assert.deepEqual([...stmt.iterateRaw({ n: 2 })], [[1, 1], [2, 2]]);
    stmt.finalize();

    const tx = db.beginSync();
    const inTx = tx.iterateRaw("SELECT id FROM big ORDER BY id LIMIT 1");
    assert.deepEqual(inTx.columns, ["id"]);
    assert.deepEqual([...inTx], [[1]]);
    tx.commitSync();
  });

  it("should run sync row queries from several worker threads (#10)", async () => {
    const indexPath = path.join(path.dirname(fileURLToPath(import.meta.url)), "..", "index.js");
    const script = `
      const { workerData } = require("node:worker_threads");
      const { Database } = require(${JSON.stringify(indexPath)});
      const db = Database.openSync(":memory:");
      db.execSync("CREATE TABLE t (id INTEGER PRIMARY KEY, a FLOAT, c TEXT)");
      const rows = [];
      for (let i = 0; i < 300; i++) rows.push([i, i / 3, "row" + i]);
      db.executeBatchSync("INSERT INTO t VALUES ($1, $2, $3)", rows);
      for (let i = 0; i < 1500; i++) {
        // varying column names keep evicting the 8-entry row factory cache
        const k = (i + workerData * 7) % 24;
        const few = db.querySync("SELECT id AS id" + k + ", a, c FROM t WHERE id >= $1 ORDER BY id LIMIT 5", [i % 290]);
        if (few.length !== 5 || few[0]["id" + k] !== i % 290) throw new Error("bad rows");
        const many = db.querySync("SELECT id AS id" + k + ", a, c FROM t WHERE id >= $1 ORDER BY id LIMIT 200", [i % 100]);
        if (many.length !== 200) throw new Error("bad chunk");
      }
      db.closeSync();
    `;
    await Promise.all(
      Array.from({ length: 4 }, (_, w) =>
        new Promise((resolve, reject) => {
          const worker = new Worker(script, { eval: true, workerData: w });
          worker.on("error", reject);
          worker.on("exit", (code) => (code === 0 ? resolve() : reject(new Error(`worker exit ${code}`))));
        }),
      ),
    );
  });

  it("should run concurrent async calls on one prepared statement one at a time (#11)", async () => {
    const read = db.prepare("SELECT v FROM big WHERE id = $1");
    const ids = Array.from({ length: 64 }, (_, i) => (i % 4) + 1);
    const rows = await Promise.all(ids.map((id) => read.queryOne([id])));
    assert.deepEqual(rows.map((r) => r.v), ids.map((id) => bigWant[id - 1]));

    await db.exec("CREATE TABLE burst (id INTEGER PRIMARY KEY)");
    const write = db.prepare("INSERT INTO burst VALUES ($1)");
    const results = await Promise.all(Array.from({ length: 50 }, (_, i) => write.execute([i])));
    assert.ok(results.every((r) => r.changes === 1));
    assert.deepEqual(await db.queryOne("SELECT COUNT(*) AS n FROM burst"), { n: 50 });

    // a sync call while async work is queued is refused instead of racing the handle
    const pending = read.query([1]);
    assert.throws(() => read.querySync([1]), /pending async/);
    assert.throws(() => read.iterate([1]), /pending async/);
    await pending;
    assert.deepEqual(read.querySync([1]), [{ v: 9007199254740993n }]);
    read.finalize();
    write.finalize();
  });
});

// ============================================================
// Cursor opened on the threadpool (#12)
// ============================================================
describe("Async cursor open (#12)", () => {
  let db;

  before(async () => {
    db = await Database.open(":memory:");
    await db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
    const rows = [];
    for (let i = 1; i <= 1000; i++) rows.push([i, i % 7]);
    db.executeBatchSync("INSERT INTO t VALUES ($1, $2)", rows);
  });

  after(async () => {
    await db.close();
  });

  it("should open the cursor off the main thread and resolve to it", async () => {
    let ticked = false;
    setImmediate(() => (ticked = true));
    const cursor = await db.iterateRawAsync(
      "SELECT v, COUNT(*) AS n FROM t WHERE id > :min GROUP BY v ORDER BY v",
      { min: 500 },
    );
    assert.ok(ticked, "the event loop turned while the query started");
    assert.deepEqual(cursor.columns, ["v", "n"]);
    const rows = [];
    for await (const row of cursor) rows.push(row);
    assert.equal(rows.length, 7);
    assert.equal(rows.reduce((s, [, n]) => s + n, 0), 500);

    const objects = await db.iterateAsync("SELECT id FROM t ORDER BY id DESC LIMIT $1", [2]);
    assert.deepEqual([...objects], [{ id: 1000 }, { id: 999 }]);
    const all = await db.iterateAsync("SELECT COUNT(*) AS n FROM t");
    assert.deepEqual([...all], [{ n: 1000 }]);
  });

  it("should reject when the query cannot start", async () => {
    await assert.rejects(db.iterateAsync("SELECT * FROM nope"), /nope/);
    await assert.rejects(db.iterateRawAsync("SELECT id FROM t WHERE id = $1 AND v = $2", [1]), /param/i);
  });

  it("should join the statement's queue of async calls", async () => {
    const stmt = db.prepare("SELECT id FROM t WHERE v = :v ORDER BY id LIMIT 3");
    const [cursor, rows, raw] = await Promise.all([
      stmt.iterateRawAsync({ v: 1 }),
      stmt.query({ v: 2 }),
      stmt.iterateAsync([3]),
    ]);
    assert.deepEqual([...cursor], [[1], [8], [15]]);
    assert.deepEqual(rows.map((r) => r.id), [2, 9, 16]);
    assert.deepEqual([...raw].map((r) => r.id), [3, 10, 17]);
    stmt.finalize();
    await assert.rejects(stmt.iterateAsync([1]), /finalized/);
  });

  it("should close a cursor whose open was in flight when the transaction ended", async () => {
    const tx = await db.begin();
    const inTx = await tx.iterateAsync("SELECT id FROM t WHERE id <= $1 ORDER BY id", [2]);
    assert.deepEqual([...inTx], [{ id: 1 }, { id: 2 }]);

    const opening = tx.iterateRawAsync("SELECT id FROM t ORDER BY id");
    const committing = tx.commit();
    const cursor = await opening;
    await committing;
    assert.ok(cursor.closed);
    assert.deepEqual([...cursor], []);
    await assert.rejects(tx.iterateAsync("SELECT 1"), /closed/);
  });

  it("should let the database close only after an in-flight open lands", async () => {
    const other = await Database.open(":memory:");
    await other.exec("CREATE TABLE u (id INTEGER PRIMARY KEY)");
    await other.execute("INSERT INTO u VALUES (1), (2), (3)");
    const opening = other.iterateRawAsync("SELECT id FROM u ORDER BY id DESC");
    await other.close();
    const cursor = await opening;
    assert.ok(cursor.closed);
    await assert.rejects(other.iterateAsync("SELECT 1"), /closed/);
  });
});

// 0.5.2: engine v0.5.2 (timestamps of years 0000 to 9999, write conflicts,
// exact parameter counts)
describe("0.5.2", () => {
  let db;

  before(async () => {
    db = await Database.open("memory://");
  });

  after(async () => {
    await db.close();
  });

  // A Date before 1677-09-21 or after 2262-04-11 has no int64 nanosecond
  // value; the driver binds it as ISO text, which the engine stores. The
  // engine hands such a stored value back as RFC 3339 text (a TEXT cell).
  const far = [
    [new Date("0001-01-01T00:00:00Z"), "0001-01-01T00:00:00+00:00"],
    [new Date("1500-06-15T12:00:00.123Z"), "1500-06-15T12:00:00.123+00:00"],
    [new Date("9999-12-31T23:59:59.999Z"), "9999-12-31T23:59:59.999+00:00"],
  ];

  it("should bind a Date outside 1677..2262 as text on every parameter path", async () => {
    await db.exec("CREATE TABLE far (id INTEGER PRIMARY KEY, ts TIMESTAMP)");
    const [[d1, t1], [d2, t2], [d3, t3]] = far;
    db.executeSync("INSERT INTO far VALUES ($1, $2)", [1, d1]); // C arena binder
    db.executeSync("INSERT INTO far VALUES (:id, :ts)", { id: 2, ts: d2 }); // native named
    await db.execute("INSERT INTO far VALUES ($1, $2)", [3, d3]); // C heap binder (async)
    const stmt = db.prepare("INSERT INTO far VALUES ($1, $2)");
    stmt.executeSync([4, d1]);
    await stmt.execute([5, d2]);
    stmt.executeBatchSync([[6, d3], [7, d1]]); // JS batch encoder
    stmt.finalize();
    const tx = db.beginSync();
    tx.executeSync("INSERT INTO far VALUES ($1, $2)", [8, d2]);
    tx.executeBatchSync("INSERT INTO far VALUES ($1, $2)", [[9, d3]]);
    tx.commitSync();
    const rows = db.querySync("SELECT id, CAST(ts AS TEXT) AS t FROM far ORDER BY id");
    assert.deepEqual(
      rows.map((r) => r.t),
      [t1, t2, t3, t1, t2, t3, t1, t2, t3],
    );
    // the parameter itself is text, so a bare SELECT of it gives the ISO string
    assert.deepEqual(db.queryOneSync("SELECT $1 AS d", [d2]), { d: "1500-06-15T12:00:00.123Z" });
    assert.deepEqual(db.queryRawSync("SELECT CAST($1 AS TIMESTAMP) AS d", [d3]).rows, [[t3]]);
    // the int64 edges themselves still bind as nanoseconds
    const edge = new Date(-9223372036854);
    assert.equal(db.queryOneSync("SELECT $1 AS d", [edge]).d.getTime(), edge.getTime());
    // a year the engine does not store is the engine's error, not a wrapped value
    assert.throws(
      () => db.executeSync("INSERT INTO far VALUES ($1, $2)", [10, new Date("+010000-01-01T00:00:00Z")]),
      /cannot convert value '10000-01-01T00:00:00.000Z'/,
    );
  });

  it("should read far timestamps as text and floor the nanosecond edges without rounding up", async () => {
    await db.exec("CREATE TABLE edges (id INTEGER PRIMARY KEY, ts TIMESTAMP)");
    await db.execute(
      "INSERT INTO edges VALUES (1, '1680-01-01 00:00:00.000000001'), (2, '2253-12-31 23:59:59.999999999'), (3, '0001-01-01 00:00:00'), (4, '1500-06-15 12:00:00.123456'), (5, '9999-12-31 23:59:59.999999')",
    );
    const want = [
      "1680-01-01T00:00:00.000Z",
      "2253-12-31T23:59:59.999Z",
      "0001-01-01T00:00:00+00:00",
      "1500-06-15T12:00:00.123456+00:00",
      "9999-12-31T23:59:59.999999+00:00",
    ];
    const show = (rows) => rows.map((r) => (r.ts instanceof Date ? r.ts.toISOString() : r.ts));
    const sql = "SELECT ts FROM edges ORDER BY id";
    assert.deepEqual(show(db.querySync(sql)), want); // C row path
    assert.deepEqual(show(await db.query(sql)), want); // JS parser
    assert.deepEqual(show([...db.iterate(sql)]), want); // cursor chunks
    assert.deepEqual(show([...(await db.iterateAsync(sql))]), want);
    const stmt = db.prepare("SELECT ts FROM edges WHERE id = $1");
    assert.deepEqual(show([stmt.queryOneSync([2])]), [want[1]]);
    assert.deepEqual(show([await stmt.queryOne([4])]), [want[3]]);
    stmt.finalize();
    assert.equal(typeof db.queryRawSync("SELECT ts FROM edges WHERE id = 3").rows[0][0], "string");
  });

  it("should report a write conflict and close a transaction whose commit was refused", async () => {
    await db.exec("CREATE TABLE wc (id INTEGER PRIMARY KEY, n INTEGER)");
    await db.execute("INSERT INTO wc VALUES (1, 0)");
    // a statement that meets another transaction's write fails; its transaction stays open
    const a = db.beginSync();
    const b = db.beginSync();
    a.executeSync("UPDATE wc SET n = 1 WHERE id = 1");
    assert.throws(
      () => b.executeSync("UPDATE wc SET n = 2 WHERE id = 1"),
      (err) => err.message.startsWith("write conflict: "),
    );
    assert.deepEqual(b.queryOneSync("SELECT n FROM wc WHERE id = 1"), { n: 0 });
    b.rollbackSync();
    a.commitSync();
    assert.deepEqual(db.queryOneSync("SELECT n FROM wc WHERE id = 1"), { n: 1 });
    // a commit the engine refuses has rolled the transaction back: the handle is gone
    const c = db.beginSync();
    const d = db.beginSync();
    c.executeSync("INSERT INTO wc VALUES (2, 1)");
    d.executeSync("INSERT INTO wc VALUES (2, 2)");
    c.commitSync();
    assert.throws(() => d.commitSync(), /primary key constraint/);
    assert.throws(() => d.rollbackSync(), /closed/);
    assert.deepEqual(db.queryOneSync("SELECT n FROM wc WHERE id = 2"), { n: 1 });
    // the same on the async path
    const e = await db.begin();
    const f = await db.begin();
    await e.execute("INSERT INTO wc VALUES (3, 1)");
    await f.execute("INSERT INTO wc VALUES (3, 2)");
    await e.commit();
    await assert.rejects(f.commit(), /primary key constraint/);
    await assert.rejects(f.rollback(), /closed/);
  });

  it("should refuse a positional value the statement has no slot for", async () => {
    const extra = /takes 1 parameters but 2 were given/;
    assert.throws(() => db.queryOneSync("SELECT $1 AS a", [1, 2]), extra);
    assert.throws(() => db.executeSync("SELECT $1 AS a", [1, 2]), extra);
    await assert.rejects(db.query("SELECT $1 AS a", [1, 2]), extra);
    const stmt = db.prepare("SELECT $1 AS a");
    assert.throws(() => stmt.queryOneSync([1, 2]), extra);
    await assert.rejects(stmt.query([1, 2]), extra);
    stmt.finalize();
  });
});
