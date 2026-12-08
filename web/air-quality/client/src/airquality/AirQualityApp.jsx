import { useEffect, useState } from 'react';

import { fetchRows } from '../api.js';

// HBase tables (built in Hive from the EPA AirData files):
//   harshinij_aq_counties      key = state code + county code (17031)   -> info:state_name, info:county_name
//   harshinij_aq_county_month  key = county + year + month (17031202306) -> aqi:days, aqi:aqi_total, aqi:<category>_days
//   harshinij_aq_county_hour   key = county + pollutant + hour (17031PM2507) -> reading:readings, reading:value_total_milli
// and one written by the speed layer (Spark Streaming, from AirNow):
//   harshinij_aq_latest        key = site + pollutant (170313103PM25) -> now:site_name, now:utc, now:aqi, now:value
// The speed layer also adds each new reading to harshinij_aq_county_hour.
const COUNTIES = 'harshinij_aq_counties';
const COUNTY_MONTH = 'harshinij_aq_county_month';
const COUNTY_HOUR = 'harshinij_aq_county_hour';
const LATEST = 'harshinij_aq_latest';

const YEARS = [2015, 2016, 2017, 2018, 2019, 2020, 2021, 2022, 2023, 2024];
const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

// AQI categories, worst last. Each has its column in the month table.
const CATEGORIES = [
  { key: 'good', label: 'Good', max: 50 },
  { key: 'moderate', label: 'Moderate', max: 100 },
  { key: 'usg', label: 'Unhealthy for sensitive groups', max: 150 },
  { key: 'unhealthy', label: 'Unhealthy', max: 200 },
  { key: 'very_unhealthy', label: 'Very unhealthy', max: 300 },
  { key: 'hazardous', label: 'Hazardous', max: Infinity },
];
const categoryOf = (aqi) => CATEGORIES.find((c) => aqi <= c.max);

// Reads every page of a prefix scan.
async function fetchAllRows(table, prefix) {
  const rows = [];
  let cursor;
  do {
    const page = await fetchRows(table, prefix, cursor);
    rows.push(...page.rows);
    cursor = page.next;
  } while (cursor);
  return rows;
}

// County keys all start with a digit, so ten prefix scans (0-9) return every county.
async function fetchCounties() {
  const pages = await Promise.all('0123456789'.split('').map((d) => fetchAllRows(COUNTIES, d)));
  return pages.flat().map((row) => ({
    key: row.key,
    state: row.columns['info:state_name'],
    county: row.columns['info:county_name'],
  }));
}

const num = (row, column) => Number(row.columns[column] ?? 0);

// One entry per month: {year, month, days, avgAqi, <category>: days}
function toMonths(rows) {
  return rows.map((row) => {
    const days = num(row, 'aqi:days');
    const entry = {
      year: Number(row.key.slice(5, 9)),
      month: Number(row.key.slice(9, 11)),
      days,
      aqiTotal: num(row, 'aqi:aqi_total'),
      avgAqi: days > 0 ? num(row, 'aqi:aqi_total') / days : null,
    };
    for (const c of CATEGORIES) entry[c.key] = num(row, `aqi:${c.key}_days`);
    return entry;
  });
}

// One entry per year, adding up its months.
function toYears(months) {
  const years = new Map();
  for (const m of months) {
    const y = years.get(m.year) ?? { year: m.year, days: 0, aqiTotal: 0, badDays: 0 };
    y.days += m.days;
    y.aqiTotal += m.aqiTotal;
    y.badDays += m.usg + m.unhealthy + m.very_unhealthy + m.hazardous;
    years.set(m.year, y);
  }
  return [...years.values()]
    .map((y) => ({ ...y, avgAqi: y.days > 0 ? y.aqiTotal / y.days : null }))
    .sort((a, b) => a.year - b.year);
}

// Average reading per hour of day, for each pollutant: {PM25: [24 values], OZONE: [24 values]}
function toHours(rows) {
  const hours = { PM25: Array(24).fill(null), OZONE: Array(24).fill(null) };
  for (const row of rows) {
    const match = /^\d{5}(PM25|OZONE)(\d{2})$/.exec(row.key);
    if (!match) continue;
    const readings = num(row, 'reading:readings');
    if (readings > 0) {
      hours[match[1]][Number(match[2])] = num(row, 'reading:value_total_milli') / 1000 / readings;
    }
  }
  return hours;
}

function AqiBadge({ aqi }) {
  if (aqi == null) return <span className="aq-none">–</span>;
  const c = categoryOf(aqi);
  return (
    <span className={`aq-badge aq-${c.key}`} title={c.label}>
      {Math.round(aqi)}
    </span>
  );
}

// The days of a month (or year), as one bar split by category.
function CategoryBar({ entry }) {
  const total = CATEGORIES.reduce((sum, c) => sum + entry[c.key], 0);
  if (total === 0) return null;
  return (
    <div className="aq-bar" role="img" aria-label={CATEGORIES.map((c) => `${c.label}: ${entry[c.key]} days`).join(', ')}>
      {CATEGORIES.filter((c) => entry[c.key] > 0).map((c) => (
        <span key={c.key} className={`aq-seg aq-${c.key}`} style={{ width: `${(entry[c.key] / total) * 100}%` }} />
      ))}
    </div>
  );
}

function Legend() {
  return (
    <ul className="aq-legend">
      {CATEGORIES.map((c) => (
        <li key={c.key}>
          <span className={`aq-swatch aq-${c.key}`} />
          {c.label}
        </li>
      ))}
    </ul>
  );
}

function YearsPanel({ years }) {
  // Bars show unhealthy days, relative to the worst year
  const worst = Math.max(...years.map((y) => y.badDays ?? 0), 1);
  return (
    <div className="panel">
      <h3 className="panel-title">Average AQI by year</h3>
      <table className="delay-table aq-table">
        <thead>
          <tr>
            <th scope="col">Year</th>
            <th scope="col" className="num">Avg AQI</th>
            <th scope="col" className="num">Unhealthy days*</th>
            <th scope="col" className="aq-barcol"><span className="sr-only">Chart</span></th>
          </tr>
        </thead>
        <tbody>
          {years.map((y) => (
            <tr key={y.year}>
              <th scope="row">{y.year}</th>
              <td className="num"><AqiBadge aqi={y.avgAqi} /></td>
              <td className="num">{y.badDays}</td>
              <td className="aq-barcol">
                <div className="aq-track">
                  <span className="aq-fill" style={{ width: `${((y.badDays ?? 0) / worst) * 100}%` }} />
                </div>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      <p className="aq-note">* Unhealthy for sensitive groups or worse (AQI above 100).</p>
    </div>
  );
}

function MonthsPanel({ months, year }) {
  const rows = months.filter((m) => m.year === year).sort((a, b) => a.month - b.month);
  return (
    <div className="panel">
      <h3 className="panel-title">Month by month, {year}</h3>
      {rows.length === 0 ? (
        <p className="status">No readings for {year}.</p>
      ) : (
        <>
          <table className="delay-table aq-table">
            <thead>
              <tr>
                <th scope="col">Month</th>
                <th scope="col" className="num">Avg AQI</th>
                <th scope="col" className="num">Days</th>
                <th scope="col" className="aq-barcol">Days by category</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((m) => (
                <tr key={m.month}>
                  <th scope="row">{MONTHS[m.month - 1]}</th>
                  <td className="num"><AqiBadge aqi={m.avgAqi} /></td>
                  <td className="num">{m.days}</td>
                  <td className="aq-barcol"><CategoryBar entry={m} /></td>
                </tr>
              ))}
            </tbody>
          </table>
          <Legend />
        </>
      )}
    </div>
  );
}

function HoursPanel({ hours }) {
  const hasPm = hours.PM25.some((v) => v != null);
  const hasOzone = hours.OZONE.some((v) => v != null);
  if (!hasPm && !hasOzone) {
    return (
      <div className="panel">
        <h3 className="panel-title">Time of day (average since 2015)</h3>
        <p className="aq-note">No hourly PM2.5 or ozone monitor in this county.</p>
      </div>
    );
  }
  const maxPm = Math.max(...hours.PM25.map((v) => v ?? 0), 0.001);
  const maxOzone = Math.max(...hours.OZONE.map((v) => v ?? 0), 0.001);
  const label = (h) => (h === 0 ? '12 AM' : h < 12 ? `${h} AM` : h === 12 ? '12 PM' : `${h - 12} PM`);
  return (
    <div className="panel">
      <h3 className="panel-title">Time of day (average since 2015)</h3>
      <table className="delay-table aq-table aq-hours">
        <thead>
          <tr>
            <th scope="col">Hour</th>
            {hasPm && <th scope="col" className="num">PM2.5 <span className="aq-unit">(µg/m³)</span></th>}
            {hasOzone && <th scope="col" className="num">Ozone <span className="aq-unit">(ppb)</span></th>}
          </tr>
        </thead>
        <tbody>
          {hours.PM25.map((_, h) => (
            <tr key={h}>
              <th scope="row">{label(h)}</th>
              {hasPm && (
                <td className="num">
                  <span className="aq-hourbar aq-pm" style={{ width: `${((hours.PM25[h] ?? 0) / maxPm) * 60}%` }} />
                  {hours.PM25[h] == null ? '–' : hours.PM25[h].toFixed(1)}
                </td>
              )}
              {hasOzone && (
                <td className="num">
                  <span className="aq-hourbar aq-oz" style={{ width: `${((hours.OZONE[h] ?? 0) / maxOzone) * 60}%` }} />
                  {/* stored in ppm x 1000, which is ppb */}
                  {hours.OZONE[h] == null ? '–' : (hours.OZONE[h] * 1000).toFixed(0)}
                </td>
              )}
            </tr>
          ))}
        </tbody>
      </table>
      {!hasPm && <p className="aq-note">No hourly PM2.5 monitor in this county.</p>}
      {!hasOzone && <p className="aq-note">No hourly ozone monitor in this county.</p>}
    </div>
  );
}

// Latest reading at each site in the county, worst first
function toLatest(rows) {
  return rows
    .map((row) => ({
      key: row.key,
      site: row.columns['now:site_name'] || row.key.slice(0, 9),
      pollutant: row.key.slice(9) === 'PM25' ? 'PM2.5' : 'Ozone',
      aqi: num(row, 'now:aqi'),
      value: num(row, 'now:value'),
      utc: row.columns['now:utc'],
    }))
    .sort((a, b) => b.aqi - a.aqi);
}

function NowPanel({ latest }) {
  if (latest.length === 0) {
    return (
      <div className="panel">
        <h3 className="panel-title">Right now</h3>
        <p className="aq-note">No live readings for this county yet.</p>
      </div>
    );
  }
  const worst = latest[0];
  const worstCategory = categoryOf(worst.aqi);
  const time = (utc) => new Date(`${utc}:00Z`).toLocaleString([], { month: 'short', day: 'numeric', hour: 'numeric' });
  return (
    <div className="panel">
      <h3 className="panel-title">Right now</h3>
      <p className="aq-now">
        <span className={`aq-badge aq-${worstCategory.key}`}>{worst.aqi}</span>
        {worstCategory.label}, the highest of {latest.length} live reading{latest.length === 1 ? '' : 's'}
      </p>
      <table className="delay-table aq-table">
        <thead>
          <tr>
            <th scope="col">Site</th>
            <th scope="col">Pollutant</th>
            <th scope="col" className="num">AQI</th>
            <th scope="col" className="num">Reading</th>
            <th scope="col">As of</th>
          </tr>
        </thead>
        <tbody>
          {latest.map((r) => (
            <tr key={r.key}>
              <th scope="row">{r.site}</th>
              <td>{r.pollutant}</td>
              <td className="num">
                <span className={`aq-swatch aq-${categoryOf(r.aqi).key}`} /> {r.aqi}
              </td>
              <td className="num">
                {/* ozone is stored in ppm, shown in ppb */}
                {r.pollutant === 'PM2.5' ? `${r.value.toFixed(1)} µg/m³` : `${Math.round(r.value * 1000)} ppb`}
              </td>
              <td>{r.utc ? time(r.utc) : '–'}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <p className="aq-note">Live hourly readings from AirNow. These are preliminary and not yet checked by EPA.</p>
    </div>
  );
}

export default function AirQualityApp() {
  const [counties, setCounties] = useState({ status: 'loading', list: [] });
  const [state, setState] = useState('Illinois');
  const [countyKey, setCountyKey] = useState('17031');
  const [year, setYear] = useState(2024);
  const [result, setResult] = useState({ status: 'idle' });

  useEffect(() => {
    fetchCounties()
      .then((list) => setCounties({ status: 'done', list }))
      .catch((err) => setCounties({ status: 'error', message: err.message, list: [] }));
  }, []);

  const states = [...new Set(counties.list.map((c) => c.state))].sort();
  const stateCounties = counties.list.filter((c) => c.state === state).sort((a, b) => a.county.localeCompare(b.county));

  async function show(e) {
    e.preventDefault();
    const chosen = counties.list.find((c) => c.key === countyKey);
    setResult({ status: 'loading' });
    const started = performance.now();
    try {
      const [monthRows, hourRows, latestRows] = await Promise.all([
        fetchAllRows(COUNTY_MONTH, countyKey),
        fetchAllRows(COUNTY_HOUR, countyKey),
        fetchAllRows(LATEST, countyKey),
      ]);
      const months = toMonths(monthRows);
      setResult({
        status: 'done',
        name: chosen ? `${chosen.county} County, ${chosen.state}` : countyKey,
        year,
        months,
        years: toYears(months),
        hours: toHours(hourRows),
        latest: toLatest(latestRows),
        totalMs: performance.now() - started,
      });
    } catch (err) {
      setResult({ status: 'error', message: err.message });
    }
  }

  return (
    <div className="page">
      <nav className="topnav" />
      <main className="card">
        <header className="brand">
          <span className="logo" aria-hidden="true">☁</span>
          <div>
            <h1>Air Quality by County</h1>
            <p className="lede">How clean is the air where you live, and when is it at its worst?</p>
          </div>
        </header>

        {counties.status === 'error' && <p className="status error" role="alert">{counties.message}</p>}

        <form className="aq-form" onSubmit={show}>
          <label className="aq-field">
            <span>State</span>
            <select
              value={state}
              disabled={counties.status !== 'done'}
              onChange={(e) => {
                setState(e.target.value);
                const first = counties.list
                  .filter((c) => c.state === e.target.value)
                  .sort((a, b) => a.county.localeCompare(b.county))[0];
                setCountyKey(first ? first.key : '');
              }}
            >
              {counties.status !== 'done' && <option>Loading…</option>}
              {states.map((s) => (
                <option key={s} value={s}>{s}</option>
              ))}
            </select>
          </label>
          <label className="aq-field">
            <span>County</span>
            <select value={countyKey} disabled={counties.status !== 'done'} onChange={(e) => setCountyKey(e.target.value)}>
              {stateCounties.map((c) => (
                <option key={c.key} value={c.key}>{c.county}</option>
              ))}
            </select>
          </label>
          <label className="aq-field">
            <span>Year</span>
            <select value={year} onChange={(e) => setYear(Number(e.target.value))}>
              {YEARS.map((y) => (
                <option key={y} value={y}>{y}</option>
              ))}
            </select>
          </label>
          <button type="submit" className="search" disabled={!countyKey || result.status === 'loading'}>
            {result.status === 'loading' ? 'Loading…' : 'Show'}
          </button>
        </form>

        {result.status === 'loading' && <p className="status" role="status">Looking up air quality…</p>}
        {result.status === 'error' && <p className="status error" role="alert">{result.message}</p>}
        {result.status === 'done' && (
          <section className="result" aria-live="polite">
            <h2 className="aq-name">{result.name}</h2>
            <NowPanel latest={result.latest} />
            {result.years.length === 0 ? (
              <p className="status">No air quality data for this county.</p>
            ) : (
              <>
                <YearsPanel years={result.years} />
                <MonthsPanel months={result.months} year={result.year} />
                <HoursPanel hours={result.hours} />
              </>
            )}
            <p className="timing">Total time {Math.round(result.totalMs)} ms</p>
          </section>
        )}
      </main>
      <footer className="credit">
        Data: US EPA AirData and AirNow · <a href="/privacy.html">Privacy</a>
      </footer>
    </div>
  );
}