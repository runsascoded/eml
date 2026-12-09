import { expect, test } from 'vitest'
import { displayName, formatAddress, initials, parseAddressList } from '../src'

test('displayName and formatAddress use whichever parts are present', () => {
  const people = [
    { name: 'Pat Board', addr: 'pat@x.invalid' },
    { name: null, addr: 'sam@x.invalid' },
    { name: 'Group', addr: null },
    { name: null, addr: null },
  ]
  expect(people.map(displayName)).toEqual(['Pat Board', 'sam@x.invalid', 'Group', '(unknown)'])
  expect(people.map(formatAddress)).toEqual(['Pat Board <pat@x.invalid>', 'sam@x.invalid', 'Group', ''])
})

test('initials: first and last names, else the first two letters', () => {
  expect([
    { name: 'Pat Q. Board', addr: null },
    { name: 'Émile Zola', addr: null },
    { name: null, addr: 'sam.manager@x.invalid' },
    { name: 'Pat (Board) Smith', addr: null },
    { name: null, addr: null },
  ].map(initials)).toEqual(['PB', 'ÉZ', 'SA', 'PS', '?'])
})

test('parseAddressList: quoted names with commas, bare addresses, escapes', () => {
  expect(parseAddressList('"Doe, Jane" <jane@x.invalid>, Bob <bob@y.invalid>, carl@z.invalid, "Al \\"A\\" B" <al@w.invalid>')).toEqual([
    { name: 'Doe, Jane', addr: 'jane@x.invalid' },
    { name: 'Bob', addr: 'bob@y.invalid' },
    { name: null, addr: 'carl@z.invalid' },
    { name: 'Al "A" B', addr: 'al@w.invalid' },
  ])
  expect([parseAddressList(''), parseAddressList(null)]).toEqual([[], []])
})
