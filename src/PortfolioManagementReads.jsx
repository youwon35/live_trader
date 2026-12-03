import * as React from "react";

const brokerLabels = {
  binance: "Binance 현물",
  "binance-futures": "Binance USD-M 선물",
  kis: "한국투자증권",
  toss: "토스증권",
  upbit: "Upbit",
};
const instrumentLabels = { etf: "ETF", spot: "현물", "usdm-perpetual": "USD-M 무기한 선물" };

function formatUnits(units, scale) {
  if (typeof units !== "string" || !/^\d+$/.test(units) || !Number.isInteger(scale) || scale < 0 || scale > 18) return "미확인";
  const digits = units.padStart(scale + 1, "0");
  const whole = scale ? digits.slice(0, -scale) : digits;
  const fraction = scale ? digits.slice(-scale).replace(/0+$/, "") : "";
  return whole.replace(/\B(?=(\d{3})+(?!\d))/g, ",") + (fraction ? `.${fraction}` : "");
}

export default function PortfolioManagementReads({ view }) {
  const { accounts = [], instruments = [] } = view || {};
  return <div className="runtime-account-list">
    {accounts.map((account) => <div key={account.broker} className="runtime-shared-cash">
      <strong>{brokerLabels[account.broker] ?? account.broker}</strong>
      <small>{account.status === "VERIFIED" ? `공용 계좌 확인 · 리비전 ${account.bindingRevision}` : "공용 계좌 미확인"}</small>
      {account.wallets?.map((wallet) => <small key={`${wallet.wallet}:${wallet.currency}`}>
        {wallet.status === "VERIFIED"
          ? `${wallet.currency} · 배정 ${formatUnits(wallet.assignedUnits, wallet.unitScale)} · 한도 잔여 ${formatUnits(wallet.remainingUnits, wallet.unitScale)}`
          : `${wallet.currency} · ${wallet.status === "STALE" ? "공용 자본 한도 갱신 필요" : "공용 자본 한도 미확인"}`}
      </small>)}
    </div>)}
    {instruments.map(({ broker, symbol, instrumentExposure: info }) => <div key={`${broker}:${symbol}:${info.route?.provider}:${info.positionDirection ?? "unknown"}`} className="runtime-shared-cash">
      <strong>{symbol} · {brokerLabels[broker] ?? broker}</strong>
      <small>{instrumentLabels[info.route?.marketType] ?? "상품 노출 미확인"}</small>
      {info.status === "VERIFIED" && <small>
        {info.exposureMultiplier !== null
          ? `${info.positionDirection === "SHORT" ? "숏" : "롱"} · 기초자산 노출 ${info.exposureMultiplier}배`
          : "포지션 방향 미확인"}
        {info.resetPeriod === "TRADING_DAY" ? " · 일일 재설정" : ""}
      </small>}
    </div>)}
  </div>;
}
