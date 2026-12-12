import { describe, expect, it } from "@effect/vitest"
import { type AvroSchema, parse } from "../src/index.js"

describe("schema validation", () => {
  const item = { type: "record", name: "app.Item", aliases: ["Entry"], fields: [] } as const

  it("rejects repeated full names across definitions and the root", () => {
    for (
      const schema of [
        { type: "record", name: "Item", fields: [{ name: "id", type: "int" }] },
        { type: "enum", name: "Item", symbols: ["A"] },
        { type: "fixed", name: "Item", size: 2 }
      ] as const
    ) {
      expect(() => parse(schema, { namespace: "app", definitions: [item] })).toThrow("Duplicate Avro name app.Item")
    }
  })

  it("rejects repeated inline declarations even when identical", () => {
    expect(() =>
      parse({
        type: "record",
        name: "Pair",
        fields: [{ name: "left", type: item }, { name: "right", type: item }]
      })
    ).toThrow("Duplicate Avro name app.Item")
  })

  it("accepts a registry cycle that includes a copy of the root", () => {
    const root = { type: "record", name: "A", fields: [{ name: "b", type: ["null", "B"] }] } as const
    const dependency = { type: "record", name: "B", fields: [{ name: "a", type: ["null", "A"] }] } as const
    const codec = parse(root, { definitions: [dependency, structuredClone(root)] })
    const value = { b: { a: null } }
    expect(codec.decode(codec.encode(value))).toEqual(value)
    expect(() => parse({ ...root, fields: [] }, { definitions: [dependency, root] })).toThrow("Duplicate Avro name A")
  })

  it("rejects duplicate record fields and enum symbols", () => {
    expect(() =>
      parse({
        type: "record",
        name: "R",
        fields: [{ name: "x", type: "int" }, { name: "x", type: "string" }]
      })
    ).toThrow("Duplicate Avro field x")
    expect(() => parse({ type: "enum", name: "E", symbols: ["A", "B", "A"] })).toThrow("Duplicate Avro symbol A")
  })

  it("rejects empty and directly nested unions, including wrapped unions", () => {
    expect(() => parse([])).toThrow("Empty Avro union")
    expect(() => parse(["null", ["int", "string"]])).toThrow("Nested Avro union")
    expect(() => parse([{ type: ["int", "string"], logicalType: "custom" }])).toThrow("Nested Avro union")
  })

  it("checks branch identity by underlying type or resolved full name", () => {
    const unions: ReadonlyArray<AvroSchema> = [
      ["long", { type: "long", logicalType: "timestamp-millis" }],
      [{ type: "array", items: "int" }, { type: "array", items: "string" }],
      [{ type: "map", values: "int" }, { type: "map", values: "string" }],
      [item, "Item"],
      ["Entry", { type: "app.Item" }, item]
    ]
    for (const schema of unions) {
      expect(() => parse(schema, { namespace: "app" })).toThrow("Duplicate Avro union branch")
    }
    expect(() => parse(["Entry", "app.Item"], { namespace: "app", definitions: [item] }))
      .toThrow("Duplicate Avro union branch app.Item")
  })

  it("allows recursive aliases, distinct namespaces and unions inside collections", () => {
    const codec = parse({
      type: "record",
      name: "app.Tree",
      aliases: ["Node"],
      fields: [
        { name: "children", type: { type: "array", items: ["null", "Node"] } },
        { name: "item", type: ["Entry", { type: "record", name: "other.Item", fields: [] }] }
      ]
    }, { definitions: [item] })
    const value = { children: [null, { children: [], item: {} }], item: {} }
    expect(codec.decode(codec.encode(value))).toEqual(value)
  })
})
