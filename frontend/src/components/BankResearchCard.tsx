import type { InsuranceResearch } from "./InsuranceResearchCard";

export type BankResearch = Omit<InsuranceResearch, "metrics" | "price_to_ev"> & {
  metrics?: (NonNullable<InsuranceResearch["metrics"]>[number] & {
    category: string; period: string; annualization: string; comparison: string;
  })[];
};

export function BankResearchCard({ data }: { data?: BankResearch | null }) {
  if (!data) return null;
  return <section aria-label="银行专用研究" style={{ marginBottom: 24, padding: 16, border: "1px solid #d9d9d9", borderRadius: 12, overflowWrap: "anywhere" }}>
    <h2>银行专用研究</h2>
    <p>通用筛分不能直接用于银行买入判断。当前安全边际：证据不足，无法判断。</p>
    {data.status !== "available" ? <p role="alert">{data.message}</p> : <>
      <p>报告期：{data.report_date} · 核验日：{data.reviewed_at} · 已对照官方原文，尚未完成独立双源核验</p>
      <p><a href={data.source_url} target="_blank" rel="noreferrer">{data.source_title}</a></p>
      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 260px), 1fr))", gap: 12 }}>
        {data.metrics?.map(metric => <article key={metric.key} style={{ padding: 12, background: "#f6f8fa", borderRadius: 8 }}>
          <div>{metric.category} · {metric.scope}</div>
          <strong>{metric.label}：{metric.value} {metric.unit}</strong>
          <p>{metric.period} · {metric.annualization}<br />{metric.basis}</p>
          {metric.comparison && <p>比较基期：{metric.comparison}</p>}
          <a href={`${data.source_url}#page=${metric.page}`} target="_blank" rel="noreferrer">原文 PDF 第 {metric.page} 页</a>
        </article>)}
      </div>
      <h3>尚待补充的证据与使用边界</h3>
      <ul>{data.limitations?.map(item => <li key={item}>{item}</li>)}</ul>
    </>}
  </section>;
}
