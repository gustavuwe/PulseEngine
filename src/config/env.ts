import Type, { type Static } from "typebox";
import { Value } from "typebox/value";

export const EnvSchema = Type.Object({
  NODE_ENV: Type.Union([
    Type.Literal("development"),
    Type.Literal("production"),
    Type.Literal("test")
  ], { default: "development" }),
  PORT: Type.Number({ default: 3000 }),
  HOST: Type.String({ default: "0.0.0.0" }),
  REDIS_HOST: Type.String({ default: "localhost" }),
  REDIS_PORT: Type.Number({ default: 6379 })
});

export type Env = Static<typeof EnvSchema>;

const parsedEnv = {
  NODE_ENV: process.env.NODE_ENV,
  PORT: process.env.PORT ? Number(process.env.PORT) : undefined,
  HOST: process.env.HOST,
  REDIS_HOST: process.env.REDIS_HOST,
  REDIS_PORT: process.env.REDIS_PORT ? Number(process.env.REDIS_PORT) : undefined
};

// Preenche defaults e valida usando TypeBox Value
const converted = Value.Default(EnvSchema, parsedEnv);

if (!Value.Check(EnvSchema, converted)) {
  const errors = [...Value.Errors(EnvSchema, converted)];
  console.error("Invalid environment variables:", errors);
  throw new Error("Invalid environment variables");
}

export const env: Env = converted;
