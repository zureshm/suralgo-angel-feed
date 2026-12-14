// symbolAlias.js
// Builds bidirectional alias maps between the two SENSEX option symbol
// spellings used across the stack:
//   scrip-master format: SENSEX26D1783900CE   (YY + month-code + DD)
//   wire format:         SENSEX17DEC2683900CE (DD + MMM + YY)
// Aliases are derived from each row's real expiry/strike — no format guessing.
// NIFTY rows produce no aliases (both worlds already spell them the same).

// Parse expiry in either format seen in the scrip master:
//   "17-Dec-2026" (dashed) or "17DEC2026" (compact)
function parseExpiryParts(expiryStr) {
  const s = String(expiryStr || "").trim();
  let m = s.match(/^(\d{1,2})-([A-Za-z]{3})-(\d{4})$/);
  if (!m) m = s.match(/^(\d{1,2})([A-Za-z]{3})(\d{4})$/);
  if (!m) return null;
  return { dd: m[1].padStart(2, "0"), mmm: m[2].toUpperCase(), yy: m[3].slice(-2) };
}

// DDMMMYY wire-format alias for a scrip-master row, e.g. SENSEX17DEC2683900CE.
// Returns null when the row can't be aliased.
function toWireAlias(item) {
  const symbol = String(item.symbol || "");
  const side = symbol.match(/(CE|PE)$/);
  const expiry = parseExpiryParts(item.expiry || item.expirydate || item.expiry_date);
  if (!side || !expiry || !item.name || item.strike === undefined) return null;
  const strike = String(parseFloat(item.strike));
  return `${item.name}${expiry.dd}${expiry.mmm}${expiry.yy}${strike}${side[1]}`;
}

// aliasToCanonical: wire spelling -> scrip-master symbol
// canonicalToAlias: scrip-master symbol -> wire spelling
function buildAliasMaps(rows) {
  const aliasToCanonical = {};
  const canonicalToAlias = {};
  for (const item of rows || []) {
    const symbol = String(item.symbol || "");
    const alias = toWireAlias(item);
    if (!symbol || !alias || alias === symbol) continue;
    aliasToCanonical[alias] = symbol;
    canonicalToAlias[symbol] = alias;
  }
  return { aliasToCanonical, canonicalToAlias };
}

module.exports = { buildAliasMaps, toWireAlias, parseExpiryParts };
