# REST API Contract (`v1`)

Interactive OpenAPI documentation is served at `/docs` (Swagger UI), `/redoc`, and `/openapi.json`.

All analytical endpoints return `Cache-Control: public, max-age=300` and `X-Request-ID` headers.
When `API_KEY` is configured on the server, pass `X-API-Key: <token>` on all `/api/v1/*` requests.

## Endpoints

| Method | Path | Query Parameters | Purpose |
| --- | --- | --- | --- |
| `GET` | `/healthz` | — | Container liveness probe |
| `GET` | `/readyz` | — | Readiness probe verifying readable serving snapshot |
| `GET` | `/api/v1/meta/pipeline` | — | Latest run ID, completion time, `has_synthetic_data`, DQ checks, canonical hospice total |
| `GET` | `/api/v1/hospice/trends` | `hospice_type` (`Home` \| `Facility`) | Annual discharges (canonical `AgeGroup` marginal = `316,339` total), share %, YoY % |
| `GET` | `/api/v1/hospice/demographics` | `category`, `year`, `limit`, `offset` | Paginated demographic breakdown with intra-year share % |
| `GET` | `/api/v1/hospice/counties` | `search`, `include_unknown`, `limit`, `offset` | County totals and corrected true annual averages |
| `GET` | `/api/v1/hospice/reconciliation` | — | Audit proof that all 6 demographic marginals match identically |
| `GET` | `/api/v1/fda/reactions` | `limit`, `offset` | Top adverse reactions exploded across all reactions per FAERS report |
| `GET` | `/api/v1/fda/events` | `serious_only`, `drug`, `limit`, `offset` | Paginated FAERS event reports |
| `GET` | `/api/v1/fda/recalls/summary` | — | Recall counts & unique manufacturers by FDA class |
| `GET` | `/api/v1/fda/recalls` | `classification`, `status`, `limit`, `offset` | Paginated drug enforcement recalls |
| `GET` | `/api/v1/cdc/topics` | — | Unit-safe CDC topic summaries (grouped by unit + value type) |
| `GET` | `/api/v1/cdc/indicators` | `topic`, `state`, `unit`, `limit`, `offset` | Paginated CDC chronic disease indicators |
| `GET` | `/api/v1/surveillance/daily` | — | Daily cumulative & `LAG()`-derived incident cases/deaths |

## Pagination Envelope

All paginated endpoints return:

```json
{
  "items": [...],
  "total": 60,
  "limit": 25,
  "offset": 0
}
```

## Next.js / Vercel Server Component Example

```ts
export interface HospiceTrend {
  year: number;
  hospice_type: "Home" | "Facility";
  total_discharges: number;
  year_total_discharges: number;
  share_pct: number;
  prev_year_discharges: number | null;
  yoy_change_pct: number | null;
}

const API_URL = process.env.HEALTHCARE_API_URL!;

export async function fetchHospiceTrends(): Promise<HospiceTrend[]> {
  const res = await fetch(`${API_URL}/api/v1/hospice/trends`, {
    headers: process.env.HEALTHCARE_API_KEY
      ? { "X-API-Key": process.env.HEALTHCARE_API_KEY }
      : undefined,
    next: { revalidate: 300 },
  });
  if (!res.ok) {
    throw new Error(`Failed to fetch hospice trends: HTTP ${res.status}`);
  }
  return res.json();
}
```
