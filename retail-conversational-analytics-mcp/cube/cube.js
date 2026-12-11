// A single Cube process serves the small aggregate table. No secondary pre-aggregation pipeline.
const measures = new Set([
  'gross_sales', 'credit_value', 'net_sales', 'orders', 'credit_notes',
  'units_sold', 'units_cancelled', 'average_order_value', 'credit_value_rate',
].map((name) => `SalesDaily.${name}`));

module.exports = {
  schemaPath: 'model',
  cacheAndQueueDriver: 'memory',
  scheduledRefreshTimer: false,
  // Disable SQL APIs for the application's signed tokens; only semantic data and metadata.
  contextToApiScopes: () => ['data', 'meta'],
  contextToOrchestratorId: ({ securityContext }) => {
    if (!securityContext.publicationId) throw new Error('Missing publication identity');
    return `retail_${securityContext.publicationId}`;
  },
  queryRewrite: (query, { securityContext }) => {
    const countries = securityContext.countries;
    if (!Array.isArray(countries) || countries.length === 0 || countries.includes('*')) {
      throw new Error('Explicit country permissions are required');
    }
    if (query.ungrouped || !query.measures?.length || query.measures.some((m) => !measures.has(m))) {
      throw new Error('Only approved aggregate measures are available');
    }
    if ((query.dimensions || []).some((d) => d !== 'SalesDaily.country')) {
      throw new Error('Unsupported dimension');
    }
    const times = query.timeDimensions || [];
    if (times.length !== 1 || times[0].dimension !== 'SalesDaily.business_date') {
      throw new Error('A business date range is required');
    }
    const dates = times[0].dateRange || [];
    const days = (Date.parse(dates[1]) - Date.parse(dates[0])) / 86400000;
    if (dates.length !== 2 || !Number.isFinite(days) || days < 0 || days >= 93) {
      throw new Error('Date range exceeds the allowed bounds');
    }
    // Append an AND filter; a caller's country filter can narrow this set but cannot expand it.
    query.filters = [...(query.filters || []), {
      member: 'SalesDaily.country', operator: 'equals', values: countries,
    }];
    query.limit = Math.min(query.limit || 100, 100);
    return query;
  },
};
