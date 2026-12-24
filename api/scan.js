import crypto from "node:crypto";

const BASE = "https://api.binance.com";
const MAX_PAIRS = 15;
const CONCURRENCY = 3;

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      "content-type": "application/json; charset=utf-8",
      "cache-control": "no-store"
    }
  });
}

async function binancePublic(path) {
  const response = await fetch(`${BASE}${path}`, {
    headers: { "accept": "application/json" },
    signal: AbortSignal.timeout(12000)
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    throw new Error(data.msg || `Binance public API returned HTTP ${response.status}`);
  }
  return data;
}

async function convertQuote(fromAsset, toAsset, fromAmount, apiKey, secret) {
  const timestamp = Date.now();
  const params = new URLSearchParams({
    fromAsset,
    toAsset,
    fromAmount: String(fromAmount),
    validTime: "10s",
    timestamp: String(timestamp),
    recvWindow: "10000"
  });
  const signature = crypto
    .createHmac("sha256", secret)
    .update(params.toString())
    .digest("hex");

  const response = await fetch(
    `${BASE}/sapi/v1/convert/getQuote?${params.toString()}&signature=${signature}`,
    {
      method: "POST",
      headers: {
        "X-MBX-APIKEY": apiKey,
        "accept": "application/json"
      },
      signal: AbortSignal.timeout(15000)
    }
  );

  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    throw new Error(data.msg || `Convert API returned HTTP ${response.status}`);
  }
  if (!data.toAmount || !Number.isFinite(Number(data.toAmount))) {
    throw new Error("Convert API response did not include a valid toAmount.");
  }
  return {
    toAmount: Number(data.toAmount),
    quoteId: data.quoteId ?? null,
    ratio: 0
  };
}

function walkBook(levels, quantity, side) {
  let remaining = quantity;
  let total = 0;
  for (const level of levels) {
    const price = Number(level[0]);
    const available = Number(level[1]);
    if (!(price > 0 && available > 0)) continue;
    const take = Math.min(remaining, available);
    total += take * price;
    remaining -= take;
    if (remaining <= quantity * 1e-10) break;
  }
  if (remaining > Math.max(quantity * 1e-8, 1e-12)) return null;
  return total;
}

async function mapLimit(items, limit, worker) {
  const results = new Array(items.length);
  let next = 0;
  async function run() {
    while (true) {
      const index = next++;
      if (index >= items.length) return;
      try {
        results[index] = await worker(items[index], index);
      } catch (error) {
        results[index] = { error: error?.message || "Unknown error" };
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, run));
  return results;
}

export default async function handler(request) {
  if (request.method !== "GET") {
    return json({ error: "Use GET for this scanner endpoint." }, 405);
  }

  const apiKey = process.env.BINANCE_API_KEY;
  const secret = process.env.BINANCE_API_SECRET;
  if (!apiKey || !secret) {
    return json({
      error: "Missing Vercel environment variables.",
      details: "Add BINANCE_API_KEY and BINANCE_API_SECRET in Vercel Project Settings → Environment Variables."
    }, 400);
  }

  const url = new URL(request.url);
  const capital = Number(url.searchParams.get("capital") || 100);
  const feePercent = Number(url.searchParams.get("fee") || 0.1);
  const minProfit = Number(url.searchParams.get("minProfit") || 0.1);
  const limit = Math.min(MAX_PAIRS, Math.max(3, Number(url.searchParams.get("pairs") || MAX_PAIRS)));

  if (!(capital > 0 && capital <= 100000) ||
      !(feePercent >= 0 && feePercent <= 2) ||
      !(minProfit >= 0 && minProfit <= 10000)) {
    return json({ error: "Invalid capital, fee, or minimum-profit value." }, 400);
  }

  const feeRate = feePercent / 100;

  try {
    const [exchangeInfo, tickers] = await Promise.all([
      binancePublic("/api/v3/exchangeInfo"),
      binancePublic("/api/v3/ticker/24hr")
    ]);

    const tickerMap = new Map(tickers.map(t => [t.symbol, t]));
    const candidates = exchangeInfo.symbols
      .filter(s =>
        s.status === "TRADING" &&
        s.isSpotTradingAllowed &&
        s.quoteAsset === "USDT" &&
        s.baseAsset !== "USDT" &&
        !s.symbol.includes("UPUSDT") &&
        !s.symbol.includes("DOWNUSDT") &&
        !s.symbol.includes("BULLUSDT") &&
        !s.symbol.includes("BEARUSDT")
      )
      .map(s => ({ symbol: s.symbol, asset: s.baseAsset, ticker: tickerMap.get(s.symbol) }))
      .filter(x => x.ticker && Number(x.ticker.quoteVolume) >= 100000)
      .sort((a, b) => Number(b.ticker.quoteVolume) - Number(a.ticker.quoteVolume))
      .slice(0, limit);

    const results = await mapLimit(candidates, CONCURRENCY, async item => {
      const forward = await convertQuote("USDT", item.asset, capital, apiKey, secret);
      const reverse = await convertQuote(item.asset, "USDT", forward.toAmount, apiKey, secret);
      const book = await binancePublic(`/api/v3/depth?symbol=${item.symbol}&limit=100`);

      const sellGross = walkBook(book.bids, forward.toAmount, "sell");
      const reverseSpotSpend = walkBook(book.asks, forward.toAmount, "buy");

      const forwardNet = sellGross === null ? null : sellGross * (1 - feeRate) - capital;
      const reverseNet = reverseSpotSpend === null
        ? null
        : reverse.toAmount - reverseSpotSpend * (1 + feeRate);

      const opportunities = [];
      if (forwardNet !== null && forwardNet >= minProfit) {
        opportunities.push({
          route: `Convert USDT → ${item.asset} → Spot sell`,
          netProfit: forwardNet,
          convertAmount: forward.toAmount,
          spotValue: sellGross,
          direction: "convert-to-spot"
        });
      }
      if (reverseSpotSpend !== null && reverseNet !== null && reverseNet >= minProfit) {
        opportunities.push({
          route: `Spot buy ${item.asset} → Convert to USDT`,
          netProfit: reverseNet,
          convertAmount: reverse.toAmount,
          spotValue: reverseSpotSpend,
          direction: "spot-to-convert"
        });
      }

      return {
        symbol: item.symbol,
        asset: item.asset,
        quoteVolume24h: Number(item.ticker.quoteVolume),
        opportunities
      };
    });

    const errors = results.filter(x => x?.error).map(x => x.error);
    const rows = results
      .filter(x => x && !x.error)
      .flatMap(x => x.opportunities.map(o => ({
        symbol: x.symbol,
        asset: x.asset,
        quoteVolume24h: x.quoteVolume24h,
        ...o
      })))
      .sort((a, b) => b.netProfit - a.netProfit);

    return json({
      scanned: candidates.length,
      successful: results.filter(x => x && !x.error).length,
      profitable: rows.length,
      capital,
      feePercent,
      minProfit,
      checkedAt: new Date().toISOString(),
      rows,
      errors: errors.slice(0, 5),
      note: "Indicative estimates only. Convert quotes expire quickly. Refresh and verify the quote and order-book depth immediately before any manual trade. This scanner never places orders."
    });
  } catch (error) {
    return json({
      error: error?.message || "Scanner failed.",
      hint: "Check Binance API key permissions, Vercel environment variables, and Binance API availability."
    }, 502);
  }
}