// A real row from the cluster: Cook County, Illinois, June 2023
// (hbase shell `get "harshinij_aq_county_month", "17031202306"`), as hex-encoded 8-byte big-endian longs.
export const COUNTY_MONTH_TABLE = 'harshinij_aq_county_month';
export const COOK_JUNE_KEY = '17031202306';

export const COOK_JUNE_HEX = {
  'aqi:aqi_total': '0000000000000cbd',
  'aqi:days': '000000000000001e',
  'aqi:good_days': '0000000000000002',
  'aqi:hazardous_days': '0000000000000000',
  'aqi:moderate_days': '000000000000000b',
  'aqi:unhealthy_days': '0000000000000002',
  'aqi:usg_days': '000000000000000d',
  'aqi:very_unhealthy_days': '0000000000000002',
};

export function cookJuneCells() {
  return Object.fromEntries(Object.entries(COOK_JUNE_HEX).map(([col, hex]) => [col, Buffer.from(hex, 'hex')]));
}

// The same row in HBase REST's JSON wire format.
export function cookJuneRestJson() {
  const b64 = (s) => Buffer.from(s).toString('base64');
  return {
    Row: [{
      key: b64(COOK_JUNE_KEY),
      Cell: Object.entries(COOK_JUNE_HEX).map(([col, hex]) => ({
        column: b64(col),
        timestamp: 1795377921000,
        $: Buffer.from(hex, 'hex').toString('base64'),
      })),
    }],
  };
}