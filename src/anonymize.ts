import { createHash } from "crypto";
import { ObjectId } from "mongodb";

export interface Address {
  line1?: string;
  line2?: string;
  postcode?: string;
  city?: string;
  state?: string;
  country?: string;
}

export interface Customer {
  _id: ObjectId;
  firstName?: string;
  lastName?: string;
  email?: string;
  address?: Address;
  createdAt?: Date;
  [key: string]: unknown;
}

const ALPHABET =
  "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
const TOKEN_LENGTH = 8;

const PEPPER = "deterministic-anonymiser";

function hashToToken(value: string): string {
  const hash = createHash("sha256").update(PEPPER).update(value).digest();
  const firstBytes = hash.subarray(0, 16);
  let num = BigInt("0x" + firstBytes.toString("hex"));
  const base = BigInt(ALPHABET.length);

  let token = "";
  for (let i = 0; i < TOKEN_LENGTH; i += 1) {
    const index = Number(num % base);
    token += ALPHABET[index];
    num /= base;
  }

  return token;
}

function anonymizeString(value?: string | null): string | undefined {
  if (!value) {
    return value ?? undefined;
  }

  return hashToToken(value);
}

function anonymizeEmail(email?: string | null): string | undefined {
  if (!email) {
    return email ?? undefined;
  }

  const [localPart, ...rest] = email.split("@");
  if (!localPart || rest.length === 0) {
    return anonymizeString(email);
  }

  const domain = rest.join("@");
  return `${hashToToken(localPart)}@${domain}`;
}

export function anonymizeCustomer(doc: Customer): Customer {
  const anonymised: Customer = {
    ...doc,
    firstName: anonymizeString(doc.firstName),
    lastName: anonymizeString(doc.lastName),
    email: anonymizeEmail(doc.email),
  };

  if (doc.address) {
    anonymised.address = {
      ...doc.address,
      line1: anonymizeString(doc.address.line1),
      line2: anonymizeString(doc.address.line2),
      postcode: anonymizeString(doc.address.postcode),
    };
  }

  return anonymised;
}
