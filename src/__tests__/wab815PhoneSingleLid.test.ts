// WAB-815: one phone keeps one LID. In production a phone got a second wabot_lidMappings row after a re-pair, which
// made the identity resolver mark the contact as conflicted. Every write path now refuses a pair that would give a
// phone a second LID (the first LID stays), also when writers of one handler race. Two handlers of one account racing
// for one phone is an accepted limitation (owner decision). Real mongod with the store's own indexes.
/* eslint-disable @typescript-eslint/no-require-imports */
jest.mock('baileys', () => require('./helpers/baileysDouble').baileysMock)
jest.mock('baileys/lib/Types/LabelAssociation', () => ({ LabelAssociationType: { Chat: 'label_jid', Message: 'label_message' } }), { virtual: true })

import { EventEmitter } from 'events'
import { DB, Harness, PREFIX, S, startMongo } from './helpers/storeHarness'
import { makeEnhancedMongoDBStore } from '../makeEnhancedMongoDBStore'
import { ConnectionManager } from '../utils/connectionManager'
import { LidHandler } from '../utils/lidHandler'
import { flushBurst } from '../utils/burstLog'

jest.setTimeout(60000)

const P = '60123458011@s.whatsapp.net'
const P_CUS = '60123458011@c.us'
const Q1 = '60123458022@s.whatsapp.net'
const Q2 = '60123458033@s.whatsapp.net'
const L1 = '987658001@lid'
const L2 = '987658002@lid'
const KEPT = '[LidHandler] LID kept by existing owner'

let h: Harness
let seq = 0
const stores: any[] = []
const newInstance = () => `wab815-${++seq}-${Date.now()}`
const contacts = () => h.raw.db(DB).collection(`${PREFIX}contacts`)
const mappings = () => h.raw.db(DB).collection(`${PREFIX}lidMappings`)
const messages = () => h.raw.db(DB).collection(`${PREFIX}messages`)
const lidsOf = async (instanceId: string, phone = P) => {
    const digits = phone.split('@')[0]
    const rows = await mappings().find({ instanceId, phoneNumber: { $in: [phone, `${digits}@c.us`, digits] } }).toArray()
    return rows.map((row) => row.lid).sort()
}
const contactLid = async (instanceId: string, phone = P) => (await contacts().findOne({ instanceId, id: phone }))?.lid ?? null
/** P already holds L1 in contacts and lidMappings. */
const holdL1 = async (instanceId: string) => {
    await contacts().insertOne({ instanceId, id: P, lid: L1 })
    await mappings().insertOne({ instanceId, lid: L1, phoneNumber: P, firstSeen: new Date(Date.now() - 60000) })
}

const make = async (instanceId: string, extra: Record<string, unknown> = {}) => {
    const store: any = await makeEnhancedMongoDBStore({
        uri: h.uri,
        database: DB,
        instanceId,
        collectionPrefix: PREFIX,
        useSharedConnections: true,
        debounceHistoryEvents: false,
        logLevel: 'error',
        lidHandler: { enableCache: false },
        events: { 'lid-mapping.update': { enabled: true }, 'contacts.upsert': { enabled: true }, 'messages.upsert': { enabled: true } },
        ...extra,
    } as any)
    stores.push(store)
    const ev = new EventEmitter()
    store.bind(ev)
    return { store, ev }
}
const handler = async (instanceId: string) => {
    const lid = new LidHandler(instanceId, { enableCache: false, skipIndexCreation: true } as any)
    await lid.initialize(h.raw.db(DB), PREFIX)
    return lid
}
const waitFor = async (check: () => Promise<boolean>, timeoutMs = 5000) => {
    const deadline = Date.now() + timeoutMs
    while (Date.now() < deadline) {
        if (await check()) return true
        await new Promise((r) => setTimeout(r, 50))
    }
    return false
}
const settle = () => new Promise((r) => setTimeout(r, 400))
const liveMessage = (id: string, key: Record<string, unknown>) => ({ key: { id, fromMe: false, ...key }, message: { conversation: id }, messageTimestamp: S + 10 })

beforeAll(async () => { h = await startMongo() })
afterAll(async () => {
    await ConnectionManager.getInstance().shutdown()
    await h.stop()
})
beforeEach(() => {
    for (const level of ['error', 'warn', 'log', 'debug'] as const) jest.spyOn(console, level).mockImplementation(() => {})
})
afterEach(async () => {
    while (stores.length) {
        const s = stores.pop()
        try { s.unbind() } catch { /* already unbound */ }
        await s.close().catch(() => {})
    }
    jest.restoreAllMocks()
})

describe('WAB-815 a phone that holds a LID gets no second LID', () => {
    test('a trusted message pair for another LID saves the message under the phone but adds no mapping', async () => {
        const instanceId = newInstance()
        await holdL1(instanceId)
        const { ev } = await make(instanceId)
        ev.emit('messages.upsert', { type: 'notify', messages: [liveMessage('m1', { remoteJid: P, remoteJidAlt: L2, addressingMode: 'pn' })] })
        expect(await waitFor(async () => !!(await messages().findOne({ instanceId, 'key.id': 'm1' })))).toBe(true)
        await settle()
        expect((await messages().findOne({ instanceId, 'key.id': 'm1' }))?.key.remoteJid).toBe(P)
        expect(await lidsOf(instanceId)).toEqual([L1])
        expect(await contactLid(instanceId)).toBe(L1)
    })

    test('a refused message pair does not re-key older rows stored under the other LID', async () => {
        const instanceId = newInstance()
        await holdL1(instanceId)
        await messages().insertOne({ instanceId, jid: L2, key: { id: 'old1', remoteJid: L2, fromMe: false }, message: { conversation: 'old' }, messageTimestamp: S })
        const { ev } = await make(instanceId)
        ev.emit('messages.upsert', { type: 'notify', messages: [liveMessage('m2', { remoteJid: P, remoteJidAlt: L2, addressingMode: 'pn' })] })
        expect(await waitFor(async () => !!(await messages().findOne({ instanceId, 'key.id': 'm2' })))).toBe(true)
        await settle()
        expect((await messages().findOne({ instanceId, 'key.id': 'old1' }))?.key.remoteJid).toBe(L2)
    })

    test('lid-mapping.update for another LID is refused and counted in one burst line', async () => {
        const instanceId = newInstance()
        await holdL1(instanceId)
        const { ev } = await make(instanceId)
        // The burst counter is module-wide: report what earlier tests counted before this one starts.
        flushBurst(KEPT)
        ;(console.error as jest.Mock).mockClear()
        ev.emit('lid-mapping.update', { lid: L2, pn: P })
        await settle()
        expect(await lidsOf(instanceId)).toEqual([L1])
        expect(await contactLid(instanceId)).toBe(L1)
        flushBurst(KEPT)
        const lines = (console.error as jest.Mock).mock.calls.map((args: unknown[]) => String(args[0])).filter((line: string) => line.startsWith(KEPT))
        expect(lines).toHaveLength(1)
        expect(lines[0]).toMatch(/phone×1/)
    })

    test('a phone that holds its LID only in contacts, under the c.us spelling, is refused too', async () => {
        const instanceId = newInstance()
        await contacts().insertOne({ instanceId, id: P_CUS, lid: L1 })
        const { ev } = await make(instanceId)
        ev.emit('lid-mapping.update', { lid: L2, pn: P })
        await settle()
        expect(await mappings().countDocuments({ instanceId, lid: L2 })).toBe(0)
        expect(await contactLid(instanceId)).toBeNull()
    })

    test('the same LID stored as bare digits is not a second LID', async () => {
        const instanceId = newInstance()
        await mappings().insertOne({ instanceId, lid: L1.split('@')[0], phoneNumber: P, firstSeen: new Date() })
        const { store } = await make(instanceId)
        expect(await store.storeLookedUpLidMapping(L1, P)).toBe('stored')
        expect(await contactLid(instanceId)).toBe(L1)
        expect(await mappings().countDocuments({ instanceId, lid: L1, phoneNumber: P })).toBe(1)
    })

    test('a looked-up pair for another LID reports kept and writes nothing', async () => {
        const instanceId = newInstance()
        await holdL1(instanceId)
        const { store } = await make(instanceId)
        expect(await store.storeLookedUpLidMapping(L2, P)).toBe('kept')
        expect(await lidsOf(instanceId)).toEqual([L1])
        expect(await contactLid(instanceId)).toBe(L1)
    })

    test('the contacts backfill of a LID lookup adds no second mapping row for the phone', async () => {
        const instanceId = newInstance()
        // Legacy divergence seen in production: contacts names L2 for P while lidMappings names L1.
        await contacts().insertOne({ instanceId, id: P, lid: L2 })
        await mappings().insertOne({ instanceId, lid: L1, phoneNumber: P, firstSeen: new Date(Date.now() - 60000) })
        const lid = await handler(instanceId)
        await lid.getPhoneNumberFromLid(L2)
        await lid.getLidFromPhoneNumber(P)
        await settle()
        expect(await lidsOf(instanceId)).toEqual([L1])
    })

    // Review R2-4: with the mapping under the c.us spelling, the reverse lookup misses it and falls back to contacts.
    test('the reverse contacts backfill adds no second mapping row for the phone either', async () => {
        const instanceId = newInstance()
        await contacts().insertOne({ instanceId, id: P, lid: L2 })
        await mappings().insertOne({ instanceId, lid: L1, phoneNumber: P_CUS, firstSeen: new Date(Date.now() - 60000) })
        const lid = await handler(instanceId)
        await lid.getLidFromPhoneNumber(P)
        await settle()
        expect(await mappings().countDocuments({ instanceId, lid: L2 })).toBe(0)
    })

    test('a phone with more stored rows than the check reads counts as holding another LID', async () => {
        const instanceId = newInstance()
        // 11 spellings of L1 itself: none names another LID, but the check cannot see past its read limit.
        const digits = L1.split('@')[0]
        await mappings().insertMany([digits, ...Array.from({ length: 10 }, (_, d) => `${digits}:${d + 1}@lid`)]
            .map((lidValue) => ({ instanceId, lid: lidValue, phoneNumber: P, firstSeen: new Date() })))
        const { store } = await make(instanceId)
        expect(await store.storeLookedUpLidMapping(L1, P)).toBe('kept')
        expect(await mappings().countDocuments({ instanceId, lid: L1 })).toBe(0)
    })

    test('getMessage does not store, re-key or return a message found under another LID of the phone', async () => {
        const instanceId = newInstance()
        await holdL1(instanceId)
        await messages().insertOne({ instanceId, jid: L2, key: { id: 'g1', remoteJid: L2, fromMe: false }, message: { conversation: 'x' }, messageTimestamp: S })
        const { store } = await make(instanceId)
        expect(await store.getMessage(P, 'g1')).toBeFalsy()
        expect(await lidsOf(instanceId)).toEqual([L1])
        expect((await messages().findOne({ instanceId, 'key.id': 'g1' }))?.key.remoteJid).toBe(L2)
        // The refusal rejects only the requested JID: the message is still found under its own JID.
        expect((await store.getMessage(L2, 'g1'))?.key?.id).toBe('g1')
    })
})

describe('WAB-815 racing writers of one handler leave exactly one LID for a phone', () => {
    test('two concurrent lid-mapping.update events on one handler', async () => {
        const instanceId = newInstance()
        const { ev } = await make(instanceId)
        ev.emit('lid-mapping.update', { lid: L1, pn: P })
        ev.emit('lid-mapping.update', { lid: L2, pn: P })
        await waitFor(async () => (await lidsOf(instanceId)).length > 0)
        await settle()
        const lids = await lidsOf(instanceId)
        expect(lids).toHaveLength(1)
        expect(await contactLid(instanceId)).toBe(lids[0])
    })

    test('two concurrent moves of 2 owned LIDs to one phone; the losing owner keeps its LID', async () => {
        const instanceId = newInstance()
        await contacts().insertMany([{ instanceId, id: Q1, lid: L1 }, { instanceId, id: Q2, lid: L2 }])
        await mappings().insertMany([
            { instanceId, lid: L1, phoneNumber: Q1, firstSeen: new Date() },
            { instanceId, lid: L2, phoneNumber: Q2, firstSeen: new Date() },
        ])
        const { ev } = await make(instanceId)
        ev.emit('lid-mapping.update', { lid: L1, pn: P })
        ev.emit('lid-mapping.update', { lid: L2, pn: P })
        await settle(); await settle()
        const lids = await lidsOf(instanceId)
        expect(lids).toHaveLength(1)
        expect(await contactLid(instanceId)).toBe(lids[0])
        const [loser, loserOwner] = lids[0] === L1 ? [L2, Q2] : [L1, Q1]
        expect((await mappings().findOne({ instanceId, lid: loser }))?.phoneNumber).toBe(loserOwner)
        expect(await contactLid(instanceId, loserOwner)).toBe(loser)
    })

    test('a looked-up pair and a message pair racing for one new phone', async () => {
        const instanceId = newInstance()
        const { store, ev } = await make(instanceId)
        const lookup = store.storeLookedUpLidMapping(L1, P)
        ev.emit('messages.upsert', { type: 'notify', messages: [liveMessage('r1', { remoteJid: P, remoteJidAlt: L2, addressingMode: 'pn' })] })
        await lookup
        await waitFor(async () => !!(await messages().findOne({ instanceId, 'key.id': 'r1' })))
        await settle()
        expect(await lidsOf(instanceId)).toHaveLength(1)
    })
})

// Herdr review round 1 (R1-1, R1-2, R1-4).
describe('WAB-815 review round 1', () => {
    test('R1-1: a contacts backfill paused after its check and a write of the same handler leave one LID', async () => {
        const instanceId = newInstance()
        // A legacy contact under a device-qualified phone id, with no mapping yet.
        await contacts().insertOne({ instanceId, id: '60123458011:3@s.whatsapp.net', lid: L1 })
        const lid = await handler(instanceId)
        const target = (lid as any).lidMappingsCollection
        const original = target.updateOne.bind(target)
        let paused = false
        let release!: () => void
        const gate = new Promise<void>((resolve) => { release = resolve })
        let reached!: () => void
        const atGate = new Promise<void>((resolve) => { reached = resolve })
        jest.spyOn(target, 'updateOne').mockImplementation((async (filter: any, update: any, options?: any) => {
            if (update?.$setOnInsert && !update.$set && filter?.lid === L1 && !paused) { paused = true; reached(); await gate }
            return original(filter, update, options)
        }) as any)
        const lookup = lid.getPhoneNumberFromLid(L1)
        await Promise.race([atGate, lookup])
        expect(paused).toBe(true)
        const write = lid.storeLidMapping(L2, P)
        await new Promise((r) => setTimeout(r, 200))
        release()
        await Promise.all([lookup, write])
        expect(await lidsOf(instanceId)).toHaveLength(1)
    })

    test('R1-2: a failed mapping write re-keys no older row of a trusted message pair', async () => {
        const instanceId = newInstance()
        await messages().insertOne({ instanceId, jid: L2, key: { id: 'old2', remoteJid: L2, fromMe: false }, message: { conversation: 'old' }, messageTimestamp: S })
        const { ev } = await make(instanceId)
        jest.spyOn(LidHandler.prototype, 'storeLidMapping').mockResolvedValue('failed')
        ev.emit('messages.upsert', { type: 'notify', messages: [liveMessage('m3', { remoteJid: P, remoteJidAlt: L2, addressingMode: 'pn' })] })
        expect(await waitFor(async () => !!(await messages().findOne({ instanceId, 'key.id': 'm3' })))).toBe(true)
        await settle()
        expect((await messages().findOne({ instanceId, 'key.id': 'm3' }))?.key.remoteJid).toBe(P)
        expect((await messages().findOne({ instanceId, 'key.id': 'old2' }))?.key.remoteJid).toBe(L2)
    })

    test('R1-2: getMessage serves no message across JIDs when the mapping write fails, and caches no id-only miss', async () => {
        const instanceId = newInstance()
        await messages().insertOne({ instanceId, jid: L2, key: { id: 'g2', remoteJid: L2, fromMe: false }, message: { conversation: 'x' }, messageTimestamp: S })
        const { store } = await make(instanceId)
        const spy = jest.spyOn(LidHandler.prototype, 'storeLidMapping').mockResolvedValue('failed')
        expect(await store.getMessage(P, 'g2')).toBeFalsy()
        spy.mockRestore()
        expect((await messages().findOne({ instanceId, 'key.id': 'g2' }))?.key.remoteJid).toBe(L2)
        expect((await store.getMessage(L2, 'g2'))?.key?.id).toBe('g2')
    })

    test('R1-4: a refused trusted message pair is written once per message event', async () => {
        const instanceId = newInstance()
        await holdL1(instanceId)
        const { ev } = await make(instanceId)
        const spy = jest.spyOn(LidHandler.prototype, 'storeLidMapping')
        ev.emit('messages.upsert', { type: 'notify', messages: [liveMessage('m4', { remoteJid: P, remoteJidAlt: L2, addressingMode: 'pn' })] })
        expect(await waitFor(async () => !!(await messages().findOne({ instanceId, 'key.id': 'm4' })))).toBe(true)
        await settle()
        expect(spy.mock.calls.filter(([lidArg, phoneArg]) => lidArg === L2 && phoneArg === P)).toHaveLength(1)
        expect(await lidsOf(instanceId)).toEqual([L1])
    })
})

// Herdr review round 2 (R2-1, R1-4 legacy branch).
describe('WAB-815 review round 2', () => {
    test('R2-1: without a LID handler getMessage serves no message across JIDs, and the own JID still works', async () => {
        const instanceId = newInstance()
        await messages().insertOne({ instanceId, jid: L2, key: { id: 'g3', remoteJid: L2, fromMe: false }, message: { conversation: 'x' }, messageTimestamp: S })
        const { store } = await make(instanceId, { lidHandler: undefined })
        expect(await store.getMessage(P, 'g3')).toBeFalsy()
        expect((await store.getMessage(L2, 'g3'))?.key?.id).toBe('g3')
    })

    test('R1-4: a refused legacy pair with a device-qualified LID is written once per message event', async () => {
        const instanceId = newInstance()
        await holdL1(instanceId)
        const { ev } = await make(instanceId)
        const spy = jest.spyOn(LidHandler.prototype, 'storeLidMapping')
        ev.emit('messages.upsert', { type: 'notify', messages: [liveMessage('m5', { remoteJid: '987658002:5@lid', senderPn: P })] })
        expect(await waitFor(async () => !!(await messages().findOne({ instanceId, 'key.id': 'm5' })))).toBe(true)
        await settle()
        expect(spy.mock.calls.filter(([, phoneArg]) => phoneArg === P)).toHaveLength(1)
        expect(await lidsOf(instanceId)).toEqual([L1])
    })
})

describe('WAB-815 keeps the existing ownership behavior', () => {
    test('lid-mapping.update still moves a LID from its owner to a phone that holds no LID', async () => {
        const instanceId = newInstance()
        await contacts().insertOne({ instanceId, id: Q1, lid: L1 })
        await mappings().insertOne({ instanceId, lid: L1, phoneNumber: Q1, firstSeen: new Date() })
        const { ev } = await make(instanceId)
        ev.emit('lid-mapping.update', { lid: L1, pn: P })
        expect(await waitFor(async () => (await contactLid(instanceId)) === L1)).toBe(true)
        expect(await lidsOf(instanceId)).toEqual([L1])
        expect(await contactLid(instanceId, Q1)).toBeNull()
    })

    test('a repeat of the pair a phone already holds changes nothing', async () => {
        const instanceId = newInstance()
        await holdL1(instanceId)
        const before = await mappings().findOne({ instanceId, lid: L1 })
        const { store } = await make(instanceId)
        expect(await store.storeLookedUpLidMapping(L1, P)).toBe('stored')
        expect(await lidsOf(instanceId)).toEqual([L1])
        expect((await mappings().findOne({ instanceId, lid: L1 }))?.updatedAt).toEqual(before?.updatedAt)
    })
})
