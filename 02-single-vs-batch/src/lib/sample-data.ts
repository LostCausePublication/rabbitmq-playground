const FIRST_NAMES = [
  "Emma",
  "James",
  "Olivia",
  "Noah",
  "Sophia",
  "Liam",
  "Ava",
  "Ethan",
];

const LAST_NAMES = [
  "Smith",
  "Johnson",
  "Brown",
  "Davis",
  "Wilson",
  "Miller",
];

const CITIES = [
  "New York",
  "Chicago",
  "Austin",
  "Seattle",
  "Denver",
  "Boston",
];

const PRODUCTS = [
  "Mechanical keyboard",
  "USB-C hub",
  "Monitor arm",
  "Webcam",
  "Laptop stand",
  "Desk lamp",
];

export type OrderEvent = {
  eventId: string;
  customerName: string;
  email: string;
  city: string;
  product: string;
  amount: number;
};

export function randomOrder(): OrderEvent {
  const first = pick(FIRST_NAMES);
  const last = pick(LAST_NAMES);
  const suffix = Math.floor(Math.random() * 1000);
  return {
    eventId: crypto.randomUUID(),
    customerName: `${first} ${last}`,
    email: `${first}.${last}${suffix}@example.com`.toLowerCase(),
    city: pick(CITIES),
    product: pick(PRODUCTS),
    amount: Math.round((10 + Math.random() * 2490) * 100) / 100,
  };
}

function pick<T>(items: readonly T[]): T {
  return items[Math.floor(Math.random() * items.length)];
}
