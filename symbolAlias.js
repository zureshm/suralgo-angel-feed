// symbolAlias.js
// Builds bidirectional alias maps between the SENSEX option symbol spellings
// used across the stack:
//   scrip-master monthly: SENSEX26DEC84000CE   (YY + MMM + strike, no day)
//   scrip-master weekly:  SENSEX26D1783900CE   (YY + month-code + DD + strike)
//   wire format:          SENSEX31DEC2684000CE (DD + MMM + YY + strike)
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

// Scrip-master strikes are quoted in paise ("8400000.000000" = 84000) while
// option symbols carry the plain strike ("SENSEX26DEC84000CE"). Normalise to
// the spelling the canonical symbol itself uses so the alias matches what the
// frontend sends (SENSEX31DEC2684000CE, not SENSEX31DEC268400000CE).
function strikeFromRow(item) {
  const raw = parseFloat(item.strike);
  if (!Number.isFinite(raw)) return null;

  const symbol = String(item.symbol || "");
  const side = symbol.match(/(CE|PE)$/);
  if (!side) return null;

  const paise = String(raw / 100);
  if (symbol.endsWith(paise + side[1])) return paise;

  const rupees = String(raw);
  if (symbol.endsWith(rupees + side[1])) return rupees;

  return paise;
}

// DDMMMYY wire-format alias for a scrip-master row, e.g. SENSEX17DEC2683900CE.
// Returns null when the row can't be aliased.
function toWireAlias(item) {
  const symbol = String(item.symbol || "");
  const side = symbol.match(/(CE|PE)$/);
  const expiry = parseExpiryParts(item.expiry || item.expirydate || item.expiry_date);
  const strike = strikeFromRow(item);
  if (!side || !expiry || !item.name || !strike) return null;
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
