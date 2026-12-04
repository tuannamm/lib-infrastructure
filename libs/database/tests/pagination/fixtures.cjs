const seed = Number(process.env.PAGINATION_SEED ?? 20261201) >>> 0;
function random(initial = seed) {
  let state = initial;
  return () => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state / 0x100000000;
  };
}
const id = (n) => `00000000-0000-4000-8000-${n.toString(16).padStart(12, '0')}`;
const spec = () => ({
  sortable: {
    number: { field: 'number', type: 'number' },
    createdAt: { field: 'createdAt', type: 'date' },
    title: { field: 'title', type: 'string', maxLength: 50, collation: { locale: 'vi', strength: 2 } },
  },
  defaultSort: { by: 'number', order: 'desc' },
  limit: { default: 7, max: 25 },
  filters: ['status'], indexedShapes: [['status']],
});
const scope = { tenant: 'allowed', deletedAt: null };
function docs(count = 67, initial = seed) {
  const rng = random(initial);
  const words = ['An', 'an', 'Án', 'ban', 'BẠN', 'bạn', 'Đào', 'dao', 'Lan', 'lan'];
  const result = Array.from({ length: count }, (_, n) => ({
    _id: id(n + 1), number: Math.floor(rng() * 9) - 4,
    createdAt: new Date(Date.UTC(2026, 0, 1) + Math.floor(rng() * 8) * 86400000),
    title: words[Math.floor(rng() * words.length)],
    tenant: 'allowed', deletedAt: null, status: n % 3 ? 'open' : 'closed',
  }));
  // Fisher-Yates makes insertion order unrelated to the _id tie-breaker.
  for (let n = result.length - 1; n > 0; n--) {
    const j = Math.floor(rng() * (n + 1));
    [result[n], result[j]] = [result[j], result[n]];
  }
  return result;
}
// Independent expected-order oracle, never imported by the reference adapter.
function ordered(rows, sort, order) {
  const collator = new Intl.Collator('vi', { sensitivity: 'accent' });
  return [...rows].sort((a, b) => {
    const x = a[sort], y = b[sort];
    const primary = sort === 'title' ? collator.compare(x, y) : x < y ? -1 : x > y ? 1 : 0;
    const tie = a._id < b._id ? -1 : a._id > b._id ? 1 : 0;
    return (primary || tie) * (order === 'asc' ? 1 : -1);
  });
}
module.exports = { seed, random, id, spec, scope, docs, ordered };
