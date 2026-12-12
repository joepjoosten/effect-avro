import { expect, it } from "@effect/vitest"
import { Effect, Fiber } from "effect"
import {
  decodeContainer,
  decodeContainerRecords,
  encodeContainer,
  encodeContainerIterable,
  readContainerIterable
} from "../src/index.js"

it("streams records before EOF and closes an abandoned source", async () => {
  const file = encodeContainer("int", [1, 2], { blockSize: 1 })
  let pulls = 0
  let closed = false
  const source = async function*() {
    try {
      pulls++
      yield file
      pulls++
      await new Promise(() => {})
    } finally {
      closed = true
    }
  }
  const records = decodeContainerRecords<number>(source())
  expect(await records.next()).toMatchObject({ value: 1, done: false })
  expect(pulls).toBe(1)
  await records.return(undefined)
  expect(closed).toBe(true)
})

it("decodes arbitrary chunk boundaries and applies writer backpressure", async () => {
  for (const codec of ["null", "deflate"] as const) {
    let produced = 0
    let closed = false
    const source = async function*() {
      try {
        for (const value of [1, 2, 3]) {
          produced++
          yield value
        }
      } finally {
        closed = true
      }
    }
    const output = encodeContainerIterable("int", source(), { blockSize: 1, codec })
    const header = await output.next()
    expect(produced).toBe(0)
    const block = await output.next()
    expect(produced).toBe(1)
    const chunks = [header.value!, block.value!]
    for await (const chunk of output) chunks.push(chunk)
    expect(closed).toBe(true)
    const file = Buffer.concat(chunks)
    const values: Array<unknown> = []
    for await (
      const value of decodeContainerRecords(async function*() {
        for (const byte of file) yield new Uint8Array([byte])
      }())
    ) values.push(value)
    expect(values).toEqual([1, 2, 3])
    expect(decodeContainer(file).values).toEqual(values)
  }
})

it.effect("closes a pending input iterator when interrupted", () =>
  Effect.gen(function*() {
    let started!: () => void
    const ready = new Promise<void>((resolve) => {
      started = resolve
    })
    let returned = 0
    const input: AsyncIterable<Uint8Array> = {
      [Symbol.asyncIterator]: () => ({
        next: () => {
          started()
          return new Promise(() => {})
        },
        return: async () => {
          returned++
          return { done: true, value: undefined }
        }
      })
    }
    const fiber = yield* readContainerIterable(input).pipe(Effect.forkChild)
    yield* Effect.promise(() => ready)
    yield* Fiber.interrupt(fiber)
    expect(returned).toBe(1)
  }))

it("closes a cancelled writer", async () => {
  let closed = false
  const source = async function*() {
    try {
      yield 1
      await new Promise(() => {})
    } finally {
      closed = true
    }
  }
  const writer = encodeContainerIterable("int", source(), { blockSize: 1 })
  await writer.next()
  await writer.next()
  await writer.return(undefined)
  expect(closed).toBe(true)
})
