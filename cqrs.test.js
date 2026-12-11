const test = require("node:test");
const assert = require("node:assert/strict");
const { EventStore, AccountCommandHandler, projectAccount } = require("./cqrs");

test("EventStore enforces optimistic concurrency and supports point-in-time replay", () => {
  const store = new EventStore();
  const handler = new AccountCommandHandler(store);

  handler.execute("acc-1", { type: "OPEN_ACCOUNT", owner: "Kamau", amount: 1000 });
  handler.execute("acc-1", { type: "DEPOSIT", amount: 500 });
  handler.execute("acc-1", { type: "WITHDRAW", amount: 300 });

  const stream = store.getStream("acc-1");
  assert.equal(projectAccount(stream, 1).balance, 1000);
  assert.equal(projectAccount(stream, 2).balance, 1500);
  assert.equal(projectAccount(stream).balance, 1200);

  // Stale expectedVersion must throw optimistic concurrency error
  assert.throws(
    () => store.append("acc-1", 1, [{ type: "FUNDS_DEPOSITED", payload: { amount: 100 } }]),
    /Concurrency conflict/
  );
});

test("AccountCommandHandler blocks overdrafts and mutations on frozen accounts", () => {
  const store = new EventStore();
  const handler = new AccountCommandHandler(store);

  handler.execute("acc-2", { type: "OPEN_ACCOUNT", owner: "Amina", amount: 200 });
  assert.throws(() => handler.execute("acc-2", { type: "WITHDRAW", amount: 500 }), /Insufficient funds/);

  handler.execute("acc-2", { type: "FREEZE" });
  assert.throws(() => handler.execute("acc-2", { type: "DEPOSIT", amount: 50 }), /FROZEN/);
});
