import { sleep } from "workflow";

export interface Customer {
  id: string;
  name: string;
}

/** Three steps and a durable pause: the run survives a restart at any point. */
export async function onboardCustomer(name: string) {
  "use workflow";

  const customer = await createAccount(name);
  await provisionWorkspace(customer);
  await sleep("3s");
  const sentAt = await sendWelcomeMessage(customer);

  return { customerId: customer.id, name: customer.name, welcomedAt: sentAt };
}

async function createAccount(name: string): Promise<Customer> {
  "use step";
  return { id: crypto.randomUUID(), name };
}

async function provisionWorkspace(_customer: Customer): Promise<void> {
  "use step";
  // A real app would create the customer's resources here. A thrown error is retried.
}

async function sendWelcomeMessage(_customer: Customer): Promise<string> {
  "use step";
  return new Date().toISOString();
}
