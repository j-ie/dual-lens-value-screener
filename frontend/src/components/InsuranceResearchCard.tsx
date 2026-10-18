export type InsuranceResearch = {
  status: string;
  message?: string;
  report_date?: string;
  reviewed_at?: string;
  source_url?: string;
  source_title?: string;
  metrics?: { key: string; label: string; value: string; unit: string; scope: string; basis: string; page: number }[];
  limitations?: string[];
  price_to_ev?: { value: string; quote_date: string; ev_date: string; basis: string } | null;
};

export function InsuranceResearchCard({ data }: { data?: InsuranceResearch | null }) {
  if (!data) return null;
  return <section aria-label="保险专用研究" style={{ marginBottom: 24, padding: 16, border: "1px solid #d9d9d9", borderRadius: 12, overflowWrap: "anywhere" }}>
    <h2>保险专用研究</h2>
    <p>通用筛分仅作历史规则参考，不能据此判断保险公司是否值得买入。当前安全边际：证据不足，无法判断。</p>
    {data.status !== "available" ? <p role="alert">{data.message}</p> : <>
      <p>报告期：{data.report_date} · 核验日：{data.reviewed_at} · 已对照官方原文，尚未完成独立双源核验</p>
      <p><a href={data.source_url} target="_blank" rel="noreferrer">{data.source_title}</a></p>
      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 240px), 1fr))", gap: 12 }}>
        {data.metrics?.map(metric => <article key={metric.key} style={{ padding: 12, background: "#f6f8fa", borderRadius: 8 }}>
          <strong>{metric.label}：{metric.value} {metric.unit}</strong>
          <p>{metric.scope} · {metric.basis}</p>
          <a href={`${data.source_url}#page=${metric.page}`} target="_blank" rel="noreferrer">原文 PDF 第 {metric.page} 页</a>
        </article>)}
      </div>
      {data.price_to_ev ? <p>P/EV：{data.price_to_ev.value} 倍 · 行情日 {data.price_to_ev.quote_date} / 内含价值日 {data.price_to_ev.ev_date}<br />{data.price_to_ev.basis}</p> : <p>P/EV：暂无可用行情或每股内含价值，未计算。</p>}
      <h3>尚待补充的证据与使用边界</h3>
      <ul>{data.limitations?.map(item => <li key={item}>{item}</li>)}</ul>
    </>}
  </section>;
}
