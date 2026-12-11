class EventStore {
  constructor() {
    this.streams = new Map(); // aggregateId -> [{ version, type, payload, timestamp }]
  }

  getStream(aggregateId) {
    return [...(this.streams.get(aggregateId) || [])];
  }

  append(aggregateId, expectedVersion, events) {
    const current = this.streams.get(aggregateId) || [];
    if (current.length !== expectedVersion) {
      throw new Error(
        `Concurrency conflict on "${aggregateId}": expected v${expectedVersion}, actual v${current.length}`
      );
    }

    let version = current.length;
    const recorded = events.map((evt) => {
      version += 1;
      return {
        aggregateId,
        version,
        type: evt.type,
        payload: evt.payload,
        timestamp: new Date().toISOString(),
      };
    });

    this.streams.set(aggregateId, current.concat(recorded));
    return recorded;
  }
}

function projectAccount(events, upToVersion = Infinity) {
  const state = { id: null, owner: null, balance: 0, status: "UNINITIALIZED", version: 0 };
  for (const evt of events) {
    if (evt.version > upToVersion) break;
    state.version = evt.version;
    switch (evt.type) {
      case "ACCOUNT_OPENED":
        state.id = evt.aggregateId;
        state.owner = evt.payload.owner;
        state.balance = evt.payload.initialDeposit;
        state.status = "ACTIVE";
        break;
      case "FUNDS_DEPOSITED":
        state.balance += evt.payload.amount;
        break;
      case "FUNDS_WITHDRAWN":
        state.balance -= evt.payload.amount;
        break;
      case "ACCOUNT_FROZEN":
        state.status = "FROZEN";
        break;
    }
  }
  return state;
}

class AccountCommandHandler {
  constructor(store) {
    this.store = store;
  }

  execute(aggregateId, command) {
    const history = this.store.getStream(aggregateId);
    const current = projectAccount(history);

    if (command.type === "OPEN_ACCOUNT") {
      if (current.status !== "UNINITIALIZED") throw new Error("Account already exists");
      return this.store.append(aggregateId, 0, [
        { type: "ACCOUNT_OPENED", payload: { owner: command.owner, initialDeposit: command.amount } },
      ]);
    }

    if (current.status !== "ACTIVE") {
      throw new Error(`Cannot execute ${command.type} when account is ${current.status}`);
    }

    if (command.type === "DEPOSIT") {
      if (command.amount <= 0) throw new Error("Deposit amount must be positive");
      return this.store.append(aggregateId, current.version, [
        { type: "FUNDS_DEPOSITED", payload: { amount: command.amount } },
      ]);
    }

    if (command.type === "WITHDRAW") {
      if (command.amount <= 0) throw new Error("Withdrawal amount must be positive");
      if (current.balance < command.amount) throw new Error("Insufficient funds");
      return this.store.append(aggregateId, current.version, [
        { type: "FUNDS_WITHDRAWN", payload: { amount: command.amount } },
      ]);
    }

    if (command.type === "FREEZE") {
      return this.store.append(aggregateId, current.version, [
        { type: "ACCOUNT_FROZEN", payload: { reason: command.reason || "Compliance review" } },
      ]);
    }

    throw new Error(`Unknown command: ${command.type}`);
  }
}

if (require.main === module) {
  const store = new EventStore();
  const handler = new AccountCommandHandler(store);

  handler.execute("acct-101", { type: "OPEN_ACCOUNT", owner: "Wanjiku", amount: 5000 });
  handler.execute("acct-101", { type: "DEPOSIT", amount: 2500 });
  handler.execute("acct-101", { type: "WITHDRAW", amount: 1200 });
  handler.execute("acct-101", { type: "FREEZE", reason: "Routine audit" });

  const events = store.getStream("acct-101");
  console.log("Recorded Events:", events.length);
  console.log("Time-Travel State @ v2:", projectAccount(events, 2));
  console.log("Current Projected State @ v4:", projectAccount(events));
}

module.exports = { EventStore, AccountCommandHandler, projectAccount };
