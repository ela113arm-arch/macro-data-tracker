/* Shared phone-size Plotly presentation. Desktop layouts and observations stay unchanged. */
(() => {
  'use strict';
  if (!window.Plotly) return;
  const Plotly = window.Plotly;
  const phone = window.matchMedia('(max-width: 600px)');
  const rawPlot = Plotly.newPlot.bind(Plotly);
  const saved = new WeakMap();

  function wrapLabel(value, limit) {
    const words = String(value ?? '').split(/\s+/);
    const lines = [];
    let line = '';
    for (const word of words) {
      if (line && line.length + word.length + 1 > limit) { lines.push(line); line = word; }
      else line += (line ? ' ' : '') + word;
    }
    if (line) lines.push(line);
    return lines.join('<br>');
  }

  function compactAxis(axis = {}, maxTicks, isX, categories) {
    const result = {...axis, automargin: true, tickfont: {...axis.tickfont, size: 11}};
    if (axis.title) {
      const title = typeof axis.title === 'string' ? {text: axis.title} : {...axis.title};
      if (isX && title.text && title.text.length > 34) title.text = wrapLabel(title.text, 32);
      result.title = {...title, standoff: 5, font: {...title.font, size: 11}};
    }
    if (!isX) return result;
    const vals = axis.tickvals || (axis.type === 'category' ? (axis.categoryarray || categories) : null);
    const compactCategories = vals && vals.length <= 7 && (axis.ticktext || vals).every(v => String(v).length <= 3);
    if (vals && vals.length > maxTicks && !compactCategories) {
      const monthLabels = (axis.ticktext || vals).length === 12 && (axis.ticktext || vals).every(v => /^(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)$/.test(String(v)));
      const step = Math.ceil(vals.length / (monthLabels && maxTicks === 5 ? 6 : maxTicks));
      const indices = vals.map((_, i) => i).filter(i => i % step === 0);
      result.tickmode = 'array';
      result.tickvals = indices.map(i => vals[i]);
      result.ticktext = indices.map(i => (axis.ticktext || vals)[i]);
      result.tickangle = 0;
    } else if (axis.type === 'date' || typeof axis.dtick === 'string') {
      delete result.dtick;
      result.tickmode = 'auto';
      result.nticks = maxTicks;
      result.tickangle = 0;
      if (result.tickformat === '%b %Y') result.tickformat = "%b '%y";
    } else if (!axis.tickvals && axis.type !== 'category') {
      result.nticks = Math.min(axis.nticks || maxTicks, maxTicks);
    }
    return result;
  }

  function chartOptions(gd, data, input) {
    if (!phone.matches || gd.id === 'policy-inflation-labor-chart') return {layout: input, external: false, data};
    const layout = {...input, autosize: true};
    const traces = data || [];
    const n = traces.filter(t => t && t.showlegend !== false && t.name).length;
    const external = input.showlegend !== false && n >= 3;
    const horizontal = traces.some(t => t.type === 'bar' && t.orientation === 'h');
    const indicator = traces.some(t => t.type === 'indicator');
    const extraAxis = Object.keys(input).some(k => /^yaxis[2-9]/.test(k) && input[k]?.side === 'right');
    const width = gd.clientWidth || document.documentElement.clientWidth - 24;
    if (indicator) return {layout, external: false, data};
    const categories = traces.find(t => Array.isArray(t.x))?.x;
    const tickLimit = width < 295 ? 4 : 5;
    for (const [key, axis] of Object.entries(input)) {
      if (/^[xy]axis\d*$/.test(key) && axis) layout[key] = compactAxis(axis, tickLimit, key.startsWith('x'), categories);
    }
    layout.xaxis = compactAxis(input.xaxis || {}, tickLimit, true, categories);
    layout.yaxis = compactAxis(input.yaxis || {}, tickLimit, false);
    const m = input.margin || {};
    layout.margin = {...m,
      l: Math.min(m.l ?? 56, horizontal ? 126 : 55),
      r: extraAxis ? Math.max(m.r ?? 20, 44) : Math.min(m.r ?? 20, 24),
      t: input.title ? Math.max(m.t ?? 20, 38) : Math.min(m.t ?? 18, 28),
      b: external ? (layout.xaxis.title?.text ? 64 : 40) : Math.max(Math.min(m.b ?? 48, 76), 42)
    };
    if (external) layout.showlegend = false;
    if (horizontal) {
      const names = [...new Set(traces.flatMap(t => Array.isArray(t.y) ? t.y : []))];
      if (names.length && names.every(v => typeof v === 'string')) {
        const y = layout.yaxis;
        const values = input.yaxis?.tickvals || names;
        const labels = input.yaxis?.ticktext || values;
        layout.yaxis = {...y, type: 'category', tickmode: 'array', tickvals: values,
          ticktext: labels.map(v => wrapLabel(v, width < 295 ? 14 : 17)), tickfont: {...y.tickfont, size: 10}};
        layout.margin.l = Math.min(126, Math.round(width * .37));
        const height = Math.max(Number(input.height) || gd.clientHeight || 300, names.length * 43 + 105);
        layout.height = height;
      }
      // Space for horizontal-bar end labels, without changing their values.
      if (Array.isArray(input.xaxis?.range) && input.xaxis.range[0] === 0) {
        layout.xaxis.range = [0, input.xaxis.range[1] * 1.16];
      } else if (!input.xaxis?.range && traces.length === 1 && traces[0].textposition === 'outside') {
        const values = (Array.isArray(traces[0].x) ? traces[0].x : traces[0].text || []).map(Number);
        if (values.length && values.every(v => Number.isFinite(v) && v >= 0)) {
          layout.xaxis.range = [0, Math.max(...values) * 1.3];
        }
      }
    }
    // Keep the dates available through hover rather than overprinting adjacent markers.
    const compactData = gd.id === 'cot-brent-regression-chart'
      ? traces.map(t => t.mode === 'markers+text' ? {...t, mode: 'markers'} : t) : data;
    return {layout, external, data: compactData};
  }

  function removeLegend(gd) {
    const adjacent = gd.nextElementSibling;
    if (adjacent?.classList.contains('wd-mobile-legend')) adjacent.remove();
  }

  function seriesLegend(gd) {
    const items = (gd._fullData || []).map((t, index) => ({t, index}))
      .filter(({t}) => t.showlegend !== false && t.name);
    if (!items.length) return;
    const panel = document.createElement(items.length > 7 ? 'details' : 'div');
    panel.className = 'wd-mobile-legend';
    if (panel.tagName === 'DETAILS') {
      const summary = document.createElement('summary');
      summary.textContent = 'Series (' + items.length + ') · tap to toggle';
      panel.append(summary);
    }
    const list = document.createElement('div');
    list.className = 'wd-mobile-legend-items';
    list.setAttribute('role', 'group');
    list.setAttribute('aria-label', 'Chart series');
    for (const {t, index} of items) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.setAttribute('aria-pressed', String(t.visible !== 'legendonly' && t.visible !== false));
      btn.title = 'Toggle ' + t.name;
      const swatch = document.createElement('i');
      const marker = t.marker?.color;
      const fill = t.fill && t.fill !== 'none' && t.line?.width === 0 ? t.fillcolor : null;
      const color = fill || t.line?.color || (typeof marker === 'string' ? marker : typeof marker?.[0] === 'string' ? marker[0] : null) || t.fillcolor || '#64748b';
      swatch.style.setProperty('--series-color', color);
      swatch.dataset.dash = t.line?.dash || 'solid';
      const label = document.createElement('span');
      label.textContent = t.name;
      btn.append(swatch, label);
      btn.addEventListener('click', async () => {
        const show = btn.getAttribute('aria-pressed') !== 'true';
        const group = gd._fullData[index]?.legendgroup;
        const indices = group ? gd._fullData.map((trace, i) => trace.legendgroup === group ? i : -1).filter(i => i >= 0) : [index];
        await Plotly.restyle(gd, {visible: show ? true : 'legendonly'}, indices);
        for (const button of list.querySelectorAll('button')) {
          const trace = gd._fullData[Number(button.dataset.trace)];
          button.setAttribute('aria-pressed', String(trace.visible !== 'legendonly' && trace.visible !== false));
        }
      });
      btn.dataset.trace = String(index);
      list.append(btn);
    }
    panel.append(list);
    gd.insertAdjacentElement('afterend', panel);
  }

  Plotly.newPlot = (target, data, layout = {}, config = {}) => {
    const gd = typeof target === 'string' ? document.getElementById(target) : target;
    if (!gd) return rawPlot(target, data, layout, config);
    removeLegend(gd);
    const original = saved.get(gd);
    if (original?.height !== undefined) gd.style.height = original.height;
    const originalHeight = gd.style.height;
    const options = chartOptions(gd, data, layout);
    saved.set(gd, {data, layout, config, height: originalHeight});
    if (phone.matches && options.layout.height && options.layout.height > gd.clientHeight) gd.style.height = options.layout.height + 'px';
    return rawPlot(gd, options.data, options.layout, {...config, responsive: true, ...(phone.matches ? {displayModeBar: false} : {})}).then(chart => {
      gd.querySelectorAll('.loading').forEach(node => node.remove());
      if (options.external) seriesLegend(gd);
      return chart;
    });
  };
  // Reapply the original layout when rotating across the phone breakpoint.
  phone.addEventListener('change', () => {
    document.querySelectorAll('.js-plotly-plot').forEach(gd => {
      const state = saved.get(gd);
      if (!state) return;
      const data = state.data.map((t, i) => ({...t, visible: gd.data?.[i]?.visible ?? t.visible}));
      Plotly.newPlot(gd, data, state.layout, state.config);
    });
  });
})();
