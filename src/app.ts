import { faker } from "@faker-js/faker";
import dotenv from "dotenv";
import { MongoClient, ObjectId } from "mongodb";

import { Customer } from "./anonymize";

dotenv.config();

const uri = process.env.DB_URI ?? "";

if (!uri) {
  throw new Error("DB_URI is missing in .env");
}

const BATCH_DELAY_MS = 200;
const MIN_BATCH = 1;
const MAX_BATCH = 10;

function buildCustomer(): Customer {
  const firstName = faker.person.firstName();
  const lastName = faker.person.lastName();
  const email = faker.internet.email({ firstName, lastName });
  const address = {
    line1: faker.location.streetAddress(),
    line2: faker.location.secondaryAddress(),
    postcode: faker.location.zipCode(),
    city: faker.location.city(),
    state: faker.location.state({ abbreviated: true }),
    country: faker.location.countryCode("alpha-2"),
  };

  return {
    _id: new ObjectId(),
    firstName,
    lastName,
    email,
    address,
    createdAt: new Date(),
  };
}

async function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function run(): Promise<void> {
  const client = new MongoClient(uri);
  let shouldRun = true;

  const requestStop = (): void => {
    shouldRun = false;
  };

  process.once("SIGINT", requestStop);
  process.once("SIGTERM", requestStop);

  await client.connect();
  if (!shouldRun) {
    await client.close();
    return;
  }

  const db = client.db();
  const customers = db.collection<Customer>("customers");

  console.log("Generating customers...");

  try {
    while (shouldRun) {
      const batchSize = faker.number.int({ min: MIN_BATCH, max: MAX_BATCH });
      const docs = Array.from({ length: batchSize }, buildCustomer);
      try {
        await customers.insertMany(docs, { ordered: false });
        console.log(`Inserted ${docs.length} customers`);
      } catch (error) {
        console.error("Insert failed", error);
      }

      await sleep(BATCH_DELAY_MS);
    }
  } finally {
    try {
      await client.close();
    } catch (error) {
      console.error("Error closing Mongo client", error);
    }
  }
}

run().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
