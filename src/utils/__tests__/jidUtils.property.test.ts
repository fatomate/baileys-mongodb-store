import * as fc from 'fast-check'
import {
    areJidsEquivalent,
    canonicalPhoneJid,
    extractBaseJid,
    extractLidPhonePair,
    getJidVariations,
    isLidAndPhonePair,
    isLidFormat,
    isPhoneNumberFormat,
    normalizeJidForComparison,
    resolveStorageIdentity,
} from '../jidUtils'

// WAB-1636 Item 15: deterministic seeded property tests for Baileys JID/LID identity helpers.
// Override seed to reproduce: WAB1636_JID_SEED=12345 npm test -- src/utils/__tests__/jidUtils.property.test.ts
const SEED = Number.parseInt(process.env.WAB1636_JID_SEED || '163602', 10)
const RUNS = 1000

const digitsArb = (minLength: number, maxLength: number) =>
    fc.stringMatching(new RegExp(`^[0-9]{${minLength},${maxLength}}$`))

const deviceSuffixArb = fc.option(fc.integer({ min: 0, max: 99 }).map((d) => `:${d}`), { nil: '' })

const phoneDomainArb = fc.constantFrom('s.whatsapp.net', 'c.us')
const phoneJidArb = fc
    .tuple(digitsArb(7, 15), deviceSuffixArb, phoneDomainArb)
    .map(([digits, dev, domain]) => ({
        digits,
        dev,
        domain,
        jid: `${digits}${dev}@${domain}`,
    }))

const lidJidArb = fc
    .tuple(digitsArb(10, 18), deviceSuffixArb)
    .map(([digits, dev]) => ({
        digits,
        dev,
        jid: `${digits}${dev}@lid`,
    }))

const groupJidArb = fc
    .tuple(digitsArb(10, 18), fc.option(digitsArb(8, 12), { nil: null }))
    .map(([a, b]) => (b ? `${a}-${b}@g.us` : `${a}@g.us`))

describe('JID / LID identity properties (WAB-1636 item 15)', () => {
    it('canonicalPhoneJid normalizes s.whatsapp.net and c.us with optional device suffix idempotently and rejects LIDs/groups', () => {
        fc.assert(
            fc.property(phoneJidArb, lidJidArb, groupJidArb, (phone, lid, group) => {
                const canonical = canonicalPhoneJid(phone.jid)
                expect(canonical).toBe(`${phone.digits}@s.whatsapp.net`)
                expect(canonicalPhoneJid(canonical)).toBe(canonical)
                expect(canonicalPhoneJid(`  ${phone.jid.toUpperCase()}  `)).toBe(canonical)

                expect(canonicalPhoneJid(lid.jid)).toBeUndefined()
                expect(canonicalPhoneJid(group)).toBeUndefined()
            }),
            { seed: SEED, numRuns: RUNS }
        )
    })

    it('resolveStorageIdentity produces identical canonical {lid, phone} across pn and lid addressing modes and rejects invalid keys', () => {
        fc.assert(
            fc.property(phoneJidArb, lidJidArb, groupJidArb, (phone, lid, group) => {
                const fromPn = resolveStorageIdentity({
                    addressingMode: 'pn',
                    remoteJid: phone.jid,
                    remoteJidAlt: lid.jid,
                })
                const fromLid = resolveStorageIdentity({
                    addressingMode: 'lid',
                    remoteJid: lid.jid,
                    remoteJidAlt: phone.jid,
                })

                const expected = {
                    lid: `${lid.digits}@lid`,
                    phone: `${phone.digits}@s.whatsapp.net`,
                }
                expect(fromPn).toEqual(expected)
                expect(fromLid).toEqual(expected)

                // Groups, swapped addressing modes, and same-kind pairs must return null
                expect(
                    resolveStorageIdentity({ addressingMode: 'pn', remoteJid: group, remoteJidAlt: lid.jid })
                ).toBeNull()
                expect(
                    resolveStorageIdentity({ addressingMode: 'pn', remoteJid: lid.jid, remoteJidAlt: phone.jid })
                ).toBeNull()
                expect(
                    resolveStorageIdentity({ addressingMode: 'lid', remoteJid: phone.jid, remoteJidAlt: lid.jid })
                ).toBeNull()
            }),
            { seed: SEED + 1, numRuns: RUNS }
        )
    })

    it('isLidAndPhonePair and extractLidPhonePair are symmetric and preserve normalized LID + phone digits', () => {
        fc.assert(
            fc.property(phoneJidArb, lidJidArb, groupJidArb, (phone, lid, group) => {
                expect(isLidAndPhonePair(lid.jid, phone.jid)).toBe(true)
                expect(isLidAndPhonePair(phone.jid, lid.jid)).toBe(true)
                expect(isLidAndPhonePair(lid.jid, lid.jid)).toBe(false)
                expect(isLidAndPhonePair(phone.jid, phone.jid)).toBe(false)
                expect(isLidAndPhonePair(lid.jid, group)).toBe(false)

                const forward = extractLidPhonePair(lid.jid, phone.jid)
                const reverse = extractLidPhonePair(phone.jid, lid.jid)
                expect(forward).toEqual(reverse)
                expect(forward).toEqual({
                    lid: normalizeJidForComparison(lid.jid),
                    phoneNumber: normalizeJidForComparison(phone.jid),
                })
            }),
            { seed: SEED + 2, numRuns: RUNS }
        )
    })

    it('getJidVariations includes normalized JID without duplicates and preserves phone vs LID domain invariants', () => {
        fc.assert(
            fc.property(phoneJidArb, lidJidArb, (phone, lid) => {
                const phoneNorm = normalizeJidForComparison(phone.jid)
                const lidNorm = normalizeJidForComparison(lid.jid)

                expect(isPhoneNumberFormat(phone.jid)).toBe(true)
                expect(isLidFormat(phone.jid)).toBe(false)
                expect(isLidFormat(lid.jid)).toBe(true)
                expect(isPhoneNumberFormat(lid.jid)).toBe(false)
                expect(extractBaseJid(phone.jid)).toBe(phone.digits)
                expect(extractBaseJid(lid.jid)).toBe(lid.digits)

                // @c.us and @s.whatsapp.net both classify as phone format but stay distinct domains under areJidsEquivalent
                expect(areJidsEquivalent(`${phone.digits}@c.us`, `${phone.digits}@s.whatsapp.net`)).toBe(false)
                expect(areJidsEquivalent(phone.jid, phoneNorm)).toBe(true)
                expect(areJidsEquivalent(lid.jid, lidNorm)).toBe(true)
                expect(areJidsEquivalent('', '')).toBe(false)

                for (const jid of [phone.jid, lid.jid]) {
                    const variations = getJidVariations(jid)
                    expect(variations).toContain(normalizeJidForComparison(jid))
                    expect(new Set(variations).size).toBe(variations.length)
                    expect(variations.every((v) => v.length > 0)).toBe(true)
                }
            }),
            { seed: SEED + 3, numRuns: RUNS }
        )
    })
})
