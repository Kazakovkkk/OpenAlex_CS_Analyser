const data = JSON.parse(document.getElementById("report-data").textContent);
const byId = id => document.getElementById(id);
const annualChart = new LineChart(byId("annual-chart"));
const growthChart = new LineChart(byId("growth-chart"));
const number = new Intl.NumberFormat("ru-RU", {maximumFractionDigits: 2});
const compact = new Intl.NumberFormat("ru-RU", {notation: "compact", maximumFractionDigits: 1});
const percent = new Intl.NumberFormat("ru-RU", {style: "percent", maximumFractionDigits: 2});
const nameOrder = new Intl.Collator("ru", {numeric: true});
const unavailable = "Недоступно";
const quarterlyLabel = period => Math.floor(period / 4) + " Q" + (period % 4 + 1);
const fraction = value => value === null ? unavailable : percent.format(value);
const numeric = value => value === null ? unavailable : number.format(value);
const axisNumber = value => value >= 10000 ? compact.format(value) : number.format(value);
const axisPercentFormat = new Intl.NumberFormat("ru-RU", {style: "percent", maximumSignificantDigits: 3});
const axisPercent = value => axisPercentFormat.format(value / 100);
const palette = ["#5544ad", "#08766c", "#b14c37", "#215d9f", "#a04478", "#786219", "#743faa", "#316d38"];
const lineColor = index => palette[index] ?? "hsl(" + (index * 137.5 % 360) + " 57% 37%)";

function addSelectOptions(select, pairs) {
  pairs.forEach(([value, label]) => {
    const option = element("option", label);
    option.value = value;
    select.append(option);
  });
}

function selectYearRange(start, end, years) {
  const options = years.map(year => [year, year]);
  addSelectOptions(start, options);
  addSelectOptions(end, options);
  start.disabled = end.disabled = !years.length;
  if (!years.length) return;
  const lastYear = years[years.length - 1];
  start.value = String(years.find(year => year >= lastYear - 29));
  end.value = String(lastYear);
}

function renderLegend(id, items) {
  byId(id).replaceChildren(...items.map(item => {
    const line = element("li");
    const mark = element("span", undefined, "legend-mark" + (item.style ? " " + item.style : ""));
    mark.setAttribute("aria-hidden", "true");
    if (item.color) mark.style.setProperty("--series-color", item.color);
    line.append(mark, element("span", item.name));
    return line;
  }));
}

function categoryOption(category, type, checked, count) {
  const label = element("label", undefined, "category-option");
  const input = element("input");
  input.type = type;
  input.value = category.id;
  input.checked = checked;
  if (type === "radio") input.name = "growth-category";
  label.append(input, element("span", category.name));
  if (count !== undefined) {
    const badge = element("span", number.format(count), "category-count");
    badge.setAttribute("aria-label", "Интервалов: " + count);
    label.append(badge);
  }
  return label;
}

function renderOptions(target, rows) {
  const scroll = target.scrollTop;
  target.replaceChildren(...(rows.length ? rows : [element("p", "Категории не найдены.", "list-empty")]));
  target.scrollTop = scroll;
}

function matches(name, searchId) {
  return name.toLocaleLowerCase("ru").includes(byId(searchId).value.trim().toLocaleLowerCase("ru"));
}

const annualSelected = {
  topic: new Set(data.annual.topic.slice(0, 5).map(category => category.id)),
  subfield: new Set(data.annual.subfield.slice(0, 5).map(category => category.id)),
};

function annualCategories(level) {
  const direction = byId("direction").value;
  return data.annual[level].filter(category => level !== "topic" || !direction || String(category.subfield) === direction);
}

function renderAnnualList() {
  const level = byId("annual-level").value;
  const sidebar = byId("annual-sidebar");
  sidebar.hidden = level === "cs";
  byId("annual-workspace").classList.toggle("without-sidebar", sidebar.hidden);
  byId("direction-control").hidden = level !== "topic";
  byId("measure-control").hidden = level === "cs";
  if (sidebar.hidden) return;
  byId("annual-list-title").textContent = level === "topic" ? "Темы" : "Направления";
  const options = annualCategories(level).filter(category => matches(category.name, "annual-search"))
    .map(category => categoryOption(category, "checkbox", annualSelected[level].has(category.id)));
  renderOptions(byId("annual-options"), options);
}

function renderAnnualChart() {
  const level = byId("annual-level").value;
  const isCS = level === "cs";
  const asShare = !isCS && byId("measure").value === "share";
  const start = Number(byId("year-start").value);
  const end = Number(byId("year-end").value);
  const years = data.years.filter(year => year >= start && year <= end);
  const title = isCS ? "Объём CS" : asShare ? "Доля в корпусе CS" : "Взвешенный объём публикаций";
  const categories = isCS ? [{name: "Computer Science", weights: data.annualCs}]
    : annualCategories(level).filter(category => annualSelected[level].has(category.id));
  const lines = categories.map((category, index) => ({
    name: category.name, color: lineColor(index), weights: category.weights,
    values: years.map(year => {
      const weight = category.weights[year] ?? 0;
      const cs = data.annualCs[year] ?? 0;
      return asShare ? (cs ? 100 * weight / cs : null) : weight;
    }),
  }));

  byId("annual-chart-title").textContent = title;
  const note = byId("partial-year");
  note.hidden = !years.includes(data.partialYear);
  note.textContent = data.partialYear + " · неполный год";
  renderLegend("annual-legend", lines);
  annualChart.set({
    periods: years, lines, label: title, percent: asShare, marked: data.partialYear,
    tickWidth: 40, axisPeriod: String, axisValue: asShare ? axisPercent : axisNumber,
    empty: years.length ? "Выберите категории для графика." : "Годовых данных нет.",
    pointDetails(index, line) {
      const year = years[index];
      const cs = data.annualCs[year] ?? 0;
      const weight = line.weights[year] ?? 0;
      return {
        title: year + " · " + line.name,
        rows: [[isCS ? "Общий вклад CS" : "Вес категории", numeric(weight)],
          ["Объём CS", numeric(cs)], ["Доля CS", fraction(cs ? weight / cs : null)]],
        note: year === data.partialYear ? "Неполный год." : undefined,
      };
    },
  });
}

function threshold(id) {
  const input = byId(id);
  const min = Number(input.min);
  const max = input.max === "" ? Infinity : Number(input.max);
  const value = Number.isFinite(input.valueAsNumber) ? input.valueAsNumber : Number(input.defaultValue);
  return Math.min(max, Math.max(min, value));
}

function growthFilter() {
  const peak = threshold("peak-min");
  const hhi = threshold("hhi-max");
  const venue = threshold("venue-min");
  const coverage = threshold("coverage-min") / 100;
  const fwci = threshold("fwci-min");
  const volumeEnabled = byId("volume-enabled").checked;
  const venuesEnabled = byId("venues-enabled").checked && Boolean(hhi || venue || coverage);
  const fwciEnabled = byId("fwci-enabled").checked;
  return burst => {
    if (volumeEnabled && burst.peakWeight < peak) return false;
    if (venuesEnabled && (
      burst.hhi === null || burst.hhi > hhi || burst.venueWeight < venue
      || (!burst.fresh && (burst.venueCoverage === null || burst.venueCoverage < coverage))
    )) return false;
    return !fwciEnabled || burst.fresh || (burst.fwci !== null && burst.fwci >= fwci);
  };
}

function burstDetails(burst) {
  const growth = burst.preShare > 0 ? (burst.peakShare / burst.preShare - 1) : null;
  return {
    ...burst,
    title: quarterlyLabel(burst.start) + (burst.start === burst.end ? "" : " — " + quarterlyLabel(burst.end)),
    rows: [
      ["Пиковый квартал", quarterlyLabel(burst.peak)],
      ["Доля в пике", fraction(burst.peakShare)],
      ["Доля за интервал", fraction(burst.share)],
      ["Доля за 4 квартала до начала", fraction(burst.preShare)],
      ["Относительный рост", (growth > 0 ? "+" : "") + fraction(growth)],
      ["Вес пика", numeric(burst.peakWeight)],
      ["HHI площадок", numeric(burst.hhi)],
      ["Вес площадок", numeric(burst.venueWeight)],
      ["Покрытие площадок", fraction(burst.venueCoverage)],
      ["Медиана FWCI", numeric(burst.fwci)],
      ["Покрытие FWCI", fraction(burst.fwciCoverage)],
    ],
    note: burst.fresh ? "FWCI ещё не оценивается" : undefined,
  };
}

const growthCategories = Object.fromEntries(Object.entries(data.growth).map(([level, categories]) =>
  [level, categories.sort((a, b) => nameOrder.compare(a.name, b.name))]));
const growthStart = byId("growth-year-start");
const growthEnd = byId("growth-year-end");
const growthYears = [...new Set(data.quarters.map(quarter => Math.floor(quarter / 4)))];
selectYearRange(growthStart, growthEnd, growthYears);

function growthWindow() {
  const start = 4 * Number(growthStart.value);
  const end = 4 * Number(growthEnd.value) + 3;
  return {start, end, overlaps: burst => burst.start <= end && burst.end >= start};
}

function visibleGrowthFilter() {
  const {overlaps} = growthWindow();
  const passes = growthFilter();
  return burst => overlaps(burst) && passes(burst);
}

const growthSelected = Object.fromEntries(Object.entries(growthCategories).map(([level, categories]) =>
  [level, (categories.find(category => category.bursts.some(visibleGrowthFilter())) ?? categories[0])?.id]));

function renderGrowthList() {
  const level = byId("growth-level").value;
  const passes = visibleGrowthFilter();
  const hideEmpty = byId("hide-empty").checked;
  byId("growth-list-title").textContent = level === "topic" ? "Темы" : "Направления";
  const options = growthCategories[level].filter(category => matches(category.name, "growth-search"))
    .map(category => [category, category.bursts.filter(passes).length])
    .filter(([, count]) => !hideEmpty || count)
    .map(([category, count]) => categoryOption(category, "radio", growthSelected[level] === category.id, count));
  renderOptions(byId("growth-options"), options);
}

function renderGrowthChart() {
  const level = byId("growth-level").value;
  const category = growthCategories[level].find(item => item.id === growthSelected[level]);
  const {start, end, overlaps} = growthWindow();
  const quarters = data.quarters.filter(quarter => quarter >= start && quarter <= end);
  const intervals = category ? category.bursts.filter(overlaps) : [];
  const bands = intervals.filter(growthFilter()).map(burst => ({
    ...burstDetails(burst),
    start: Math.max(burst.start, start),
    end: Math.min(burst.end, end),
  }));
  const values = quarters.map(quarter => {
    const cs = data.quarterlyCs[quarter] ?? 0;
    return cs && category ? 100 * (category.weights[quarter] ?? 0) / cs : null;
  });
  const lines = category ? [
    {name: "Квартальная доля", color: palette[0], values},
    {name: "Фон Клейнберга", color: "#596477", dashed: true, style: "dashed",
      values: quarters.map(() => 100 * category.background)},
  ] : [];
  const title = category?.name ?? "Доля по кварталам";
  byId("growth-chart-title").textContent = title;
  const note = byId("preliminary-quarter");
  note.hidden = !quarters.includes(data.preliminaryQuarter);
  note.textContent = "Предварительный · " + quarterlyLabel(data.preliminaryQuarter);
  const message = byId("growth-message");
  message.hidden = !category || bands.length > 0;
  if (!message.hidden) {
    message.textContent = intervals.length ? "Интервалы этой категории скрыты текущими фильтрами."
      : "В выбранном диапазоне нет интервалов роста для этой категории.";
  }
  renderLegend("growth-legend", bands.length ? [...lines, {name: "Период роста", style: "band"}] : lines);
  growthChart.set({
    periods: quarters, lines, bands, label: title + " · доля по кварталам", percent: true,
    tickWidth: 61, marked: data.preliminaryQuarter, axisPeriod: quarterlyLabel, axisValue: axisPercent,
    empty: quarters.length ? "Нет рядов с достаточным весом для анализа." : "Квартальных данных нет.",
    pointDetails(index) {
      const quarter = quarters[index];
      const weight = category.weights[quarter] ?? 0;
      return {
        title: quarterlyLabel(quarter) + " · " + category.name,
        rows: [["Вес категории", numeric(weight)], ["Объём CS", numeric(data.quarterlyCs[quarter] ?? 0)],
          ["Доля CS", fraction(values[index] === null ? null : values[index] / 100)],
          ["Фон Клейнберга", fraction(category.background)]],
        note: quarter === data.preliminaryQuarter ? "Предварительный квартал." : undefined,
      };
    },
  });
}

const tabs = [...document.querySelectorAll('[role="tab"]')];
function activate(tab) {
  for (const button of tabs) {
    const selected = button === tab;
    button.setAttribute("aria-selected", String(selected));
    button.tabIndex = selected ? 0 : -1;
    byId(button.getAttribute("aria-controls")).hidden = !selected;
  }
  if (tab.id === "annual-tab") renderAnnualChart();
  if (tab.id === "growth-tab") renderGrowthChart();
  if (tab.id === "validation-tab") openValidationTab();
  if (tab.id === "geography-tab") renderGeographyChart();
}
for (const tab of tabs) {
  tab.addEventListener("click", () => activate(tab));
  tab.addEventListener("keydown", event => {
    const index = tabs.indexOf(tab);
    const skip = {ArrowLeft: -1, ArrowRight: 1, Home: -index, End: tabs.length - index - 1}[event.key];
    if (skip === undefined) return;
    event.preventDefault();
    const selected = tabs[(index + skip + tabs.length) % tabs.length];
    activate(selected);
    selected.focus();
  });
}

byId("snapshot").dateTime = data.snapshot;
byId("snapshot").textContent = data.snapshotLabel;
byId("version").textContent = data.version;
const from = byId("year-start"), to = byId("year-end");
selectYearRange(from, to, data.years);
addSelectOptions(byId("direction"), Object.entries(data.subfields).sort((a, b) => nameOrder.compare(a[1], b[1])));

from.addEventListener("change", () => {
  if (Number(from.value) > Number(to.value)) to.value = from.value;
  renderAnnualChart();
});
to.addEventListener("change", () => {
  if (Number(to.value) < Number(from.value)) from.value = to.value;
  renderAnnualChart();
});
for (const control of ["annual-level", "direction"]) {
  byId(control).addEventListener("change", () => { renderAnnualList(); renderAnnualChart(); });
}
byId("annual-search").addEventListener("input", renderAnnualList);
byId("measure").addEventListener("change", renderAnnualChart);
byId("annual-options").addEventListener("change", event => {
  const selection = annualSelected[byId("annual-level").value];
  const id = Number(event.target.value);
  if (event.target.checked) selection.add(id);
  else selection.delete(id);
  renderAnnualChart();
});

growthStart.addEventListener("change", () => {
  if (Number(growthStart.value) > Number(growthEnd.value)) growthEnd.value = growthStart.value;
  renderGrowthList();
  renderGrowthChart();
});
growthEnd.addEventListener("change", () => {
  if (Number(growthEnd.value) < Number(growthStart.value)) growthStart.value = growthEnd.value;
  renderGrowthList();
  renderGrowthChart();
});

byId("growth-level").addEventListener("change", () => { renderGrowthList(); renderGrowthChart(); });
byId("growth-search").addEventListener("input", renderGrowthList);
byId("hide-empty").addEventListener("change", renderGrowthList);
byId("growth-options").addEventListener("change", event => {
  growthSelected[byId("growth-level").value] = Number(event.target.value);
  renderGrowthChart();
});
for (const input of document.querySelectorAll(".filters input")) {
  input.addEventListener("input", () => { renderGrowthList(); renderGrowthChart(); });
  if (input.type === "number") {
    input.addEventListener("change", () => {
      input.value = threshold(input.id);
      renderGrowthList();
      renderGrowthChart();
    });
  }
}

renderAnnualList();
renderGrowthList();
renderAnnualChart();
