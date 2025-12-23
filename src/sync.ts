import dotenv from "dotenv";
import {
  AnyBulkWriteOperation,
  ChangeStream,
  ChangeStreamDocument,
  ChangeStreamInsertDocument,
  ChangeStreamReplaceDocument,
  ChangeStreamUpdateDocument,
  Collection,
  MongoClient,
  ResumeToken,
} from "mongodb";

import { anonymizeCustomer, Customer } from "./anonymize";

dotenv.config();

const uri = process.env.DB_URI ?? "";

if (!uri) {
  throw new Error("DB_URI is missing in .env");
}

const BATCH_SIZE = 1000;
const BATCH_TIMEOUT_MS = 1000;
const RETRY_DELAY_MS = 1000;
const RECONNECT_DELAY_MS = 1000;
const STATE_ID = "customers_sync_state";

type StateDoc = {
  _id: string;
  resumeToken?: ResumeToken;
  updatedAt?: Date;
};

type OperationWithToken = {
  operation: AnyBulkWriteOperation<Customer>;
  token: ResumeToken;
};

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function loadResumeToken(
  client: MongoClient
): Promise<ResumeToken | undefined> {
  const state = client.db().collection<StateDoc>("sync_state");
  const doc = await state.findOne({ _id: STATE_ID });
  return doc?.resumeToken;
}

async function persistResumeToken(
  client: MongoClient,
  token: ResumeToken
): Promise<void> {
  const state = client.db().collection<StateDoc>("sync_state");
  await state.updateOne(
    { _id: STATE_ID },
    { $set: { resumeToken: token, updatedAt: new Date() } },
    { upsert: true }
  );
}

function isRelevantChange(
  change: ChangeStreamDocument<Customer>
): change is
  | ChangeStreamInsertDocument<Customer>
  | ChangeStreamUpdateDocument<Customer>
  | ChangeStreamReplaceDocument<Customer> {
  return (
    change.operationType === "insert" ||
    change.operationType === "update" ||
    change.operationType === "replace"
  );
}

async function runRealtime(): Promise<void> {
  const client = new MongoClient(uri);
  await client.connect();

  const db = client.db();
  const source = db.collection<Customer>("customers");
  const target = db.collection<Customer>("customers_anonymised");

  let resumeToken = await loadResumeToken(client);
  let currentStream: ChangeStream<Customer> | null = null;
  let stopRequested = false;
  let shuttingDown = false;
  const pending: OperationWithToken[] = [];
  let flushing = false;
  const flushTimer = setInterval(() => {
    void flushBatch();
  }, BATCH_TIMEOUT_MS);

  const stop = async (): Promise<void> => {
    if (stopRequested) {
      return;
    }
    stopRequested = true;
    shuttingDown = true;
    if (flushTimer) {
      clearInterval(flushTimer);
    }
    if (currentStream) {
      await currentStream.close();
    }
    await flushBatch({ allowRetry: false });
  };

  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);

  console.log("Starting realtime sync...");

  async function flushBatch(
    options: { allowRetry?: boolean } = {}
  ): Promise<void> {
    const { allowRetry = true } = options;
    if (flushing || pending.length === 0) {
      return;
    }

    flushing = true;
    const operations = pending.splice(0, pending.length);
    const lastToken = operations[operations.length - 1]?.token;

    try {
      await target.bulkWrite(
        operations.map((item) => item.operation),
        { ordered: false }
      );

      if (lastToken) {
        await persistResumeToken(client, lastToken);
        resumeToken = lastToken;
      }
    } catch (error) {
      if (allowRetry && !stopRequested) {
        console.error("bulkWrite failed, will retry", error);
        const retryQueue = operations.concat(pending);
        pending.length = 0;
        pending.push(...retryQueue);
        await sleep(RETRY_DELAY_MS);
      } else {
        console.warn("Skipping bulkWrite retry during shutdown", error);
      }
    } finally {
      flushing = false;
    }
  }

  while (!stopRequested) {
    const options = resumeToken
      ? { fullDocument: "updateLookup" as const, resumeAfter: resumeToken }
      : { fullDocument: "updateLookup" as const };

    const pipeline = [
      {
        $match: {
          operationType: { $in: ["insert", "update", "replace"] },
        },
      },
    ];

    currentStream = source.watch(pipeline, options);

    try {
      console.log(
        resumeToken ? "Resuming change stream" : "Listening from now"
      );
      for await (const change of currentStream) {
        if (stopRequested) {
          break;
        }
        if (!isRelevantChange(change) || !change.fullDocument) {
          continue;
        }

        const anonymised = anonymizeCustomer(change.fullDocument);
        pending.push({
          operation: {
            replaceOne: {
              filter: { _id: anonymised._id },
              replacement: anonymised,
              upsert: true,
            },
          },
          token: change._id,
        });

        if (pending.length >= BATCH_SIZE) {
          await flushBatch();
        }
      }
    } catch (error) {
      if (stopRequested) {
        break;
      }
      console.error("Change stream error, retrying shortly", error);
      await flushBatch();
      await sleep(RECONNECT_DELAY_MS);
      resumeToken = await loadResumeToken(client);
    } finally {
      if (currentStream) {
        await currentStream.close();
      }
      currentStream = null;
    }
  }

  await flushBatch({ allowRetry: !shuttingDown });
  try {
    await client.close();
  } catch (error) {
    console.error("Error closing Mongo client", error);
  }
}

async function runFullReindex(): Promise<void> {
  const client = new MongoClient(uri);
  let stopRequested = false;

  const stop = (): void => {
    stopRequested = true;
    void client.close().catch((error) => {
      console.error("Error closing Mongo client", error);
    });
  };

  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
  await client.connect();

  const db = client.db();
  const source = db.collection<Customer>("customers");
  const target = db.collection<Customer>("customers_anonymised");

  console.log("Starting full reindex...");

  const cursor = source.find({}, { sort: { _id: 1 }, batchSize: BATCH_SIZE });

  let batch: Customer[] = [];
  for await (const doc of cursor) {
    if (stopRequested) {
      break;
    }

    batch.push(doc);
    if (batch.length === BATCH_SIZE) {
      await writeBatch(batch, target);
      batch = [];
    }
  }

  if (batch.length > 0) {
    await writeBatch(batch, target);
  }

  try {
    await client.close();
  } catch (error) {
    console.error("Error closing Mongo client", error);
  }
  console.log("Full reindex completed");
}

async function writeBatch(
  docs: Customer[],
  target: Collection<Customer>
): Promise<void> {
  const operations: AnyBulkWriteOperation<Customer>[] = docs.map((doc) => {
    const anonymised = anonymizeCustomer(doc);
    return {
      replaceOne: {
        filter: { _id: anonymised._id },
        replacement: anonymised,
        upsert: true,
      },
    };
  });

  await target.bulkWrite(operations, { ordered: false });
}

const isFullReindex = process.argv.includes("--full-reindex");

if (isFullReindex) {
  runFullReindex().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
} else {
  runRealtime().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
}
