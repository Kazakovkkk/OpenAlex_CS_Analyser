const emergence = data.emergence;
const topicName = id => emergence.topicNames[id] ?? `Тема ${id}`;
const precisePercent = new Intl.NumberFormat("ru-RU", {style: "percent", maximumFractionDigits: 4});
const percentagePoints = new Intl.NumberFormat("ru-RU", {signDisplay: "exceptZero", maximumFractionDigits: 4});
const validationYear = byId("validation-year");
const validationRows = byId("validation-rows");
const validationChart = new LineChart(byId("validation-chart"));
let chosenValidationTopic = null;

function analysisRow(heading, values) {
  const row = element("tr");
  const headingCell = element("th");
  headingCell.scope = "row";
  headingCell.append(heading);
  row.append(headingCell, ...values.map(value => element("td", value)));
  return row;
}

const shareIncrease = item => item.recentShare - item.priorShare;

function renderEmergenceRows(candidates) {
  byId("emergence-rows").replaceChildren(...candidates.map(item => analysisRow(topicName(item.id), [
    precisePercent.format(item.priorShare), precisePercent.format(item.recentShare),
    percentagePoints.format(100 * shareIncrease(item)), number.format(item.recentWeight),
    `${item.growingQuarters} из 4`,
  ])));
}

function renderEmergence() {
  const {current, maxPriorShare, minRecentWeight, minGrowingQuarters} = emergence;
  byId("emergence-method").textContent = `Сравниваем последние четыре завершённых квартала с предыдущими четырьмя. ` +
    `Исходная доля — до ${precisePercent.format(maxPriorShare)}, вес за последнее окно — от ${number.format(minRecentWeight)}. ` +
    `Доля должна вырасти за всё окно и хотя бы в ${minGrowingQuarters} из 4 кварталов к тем же кварталам годом ранее. ` +
    `Предварительный квартал исключён.`;
  if (!current) {
    byId("emergence-summary").textContent = "Для отбора нужны данные CS за восемь кварталов подряд.";
    return;
  }
  const {end, candidates} = current;
  byId("emergence-window").textContent = `${quarterlyLabel(end - 7)} — ${quarterlyLabel(end)}`;
  byId("emergence-summary").textContent = candidates.length ? `Отобрано тем: ${candidates.length}`
    : "Ни одна тема не прошла условия отбора.";
  const table = byId("emergence-table");
  table.hidden = !candidates.length;
  renderEmergenceRows(candidates);
  table.querySelector("thead").addEventListener("click", event => {
    const button = event.target.closest("button[data-sort]");
    if (!button) return;
    const key = button.dataset.sort;
    const heading = button.closest("th");
    const previous = heading.getAttribute("aria-sort");
    const ascending = previous ? previous === "descending" : key === "name";
    const value = key === "increase" ? shareIncrease : item => item[key];
    const compare = key === "name" ? (a, b) => nameOrder.compare(topicName(a.id), topicName(b.id))
      : (a, b) => value(a) - value(b);
    table.querySelector("[aria-sort]").removeAttribute("aria-sort");
    heading.setAttribute("aria-sort", ascending ? "ascending" : "descending");
    renderEmergenceRows([...candidates].sort((a, b) => ascending ? compare(a, b) : compare(b, a)));
    table.scrollTop = 0;
  });
}

function renderValidationChart() {
  const entry = emergence.years.find(item => item.year === Number(validationYear.value));
  const selected = entry?.candidates.find(item => item.id === chosenValidationTopic);
  byId("validation-detail").hidden = !selected;
  if (!selected) return;
  const {year} = entry;
  const name = topicName(selected.id);
  const periods = [year - 1, year, year + 1, year + 2];
  const shares = [selected.priorShare, selected.recentShare, selected.firstYearShare, selected.secondYearShare];
  byId("validation-chart-title").textContent = name;
  validationChart.set({
    periods, lines: [{name, color: palette[0], values: shares.map(value => 100 * value)}],
    marked: year, label: `${name} · доля по годам`, percent: true, tickWidth: 56,
    axisPeriod: String, axisValue: axisPercent,
    pointDetails: index => ({title: String(periods[index]), rows: [["Доля CS", precisePercent.format(shares[index])]],
      note: periods[index] === year ? "Год отбора." : undefined}),
  });
}

function renderValidation() {
  const entry = emergence.years.find(item => item.year === Number(validationYear.value));
  const candidates = entry?.candidates ?? [];
  chosenValidationTopic = candidates[0]?.id ?? null;
  byId("validation-table").hidden = !candidates.length;
  const baseline = byId("validation-baseline");
  baseline.hidden = !candidates.length;
  const summary = byId("validation-summary");
  if (!entry) {
    summary.textContent = "Для проверки нужны два года до и два года после границы отбора с данными CS за каждый квартал.";
  } else if (!candidates.length) {
    summary.textContent = "На конец выбранного года кандидатов нет.";
  } else {
    const successes = candidates.filter(item => item.sustained).length;
    summary.textContent = `Рост удержался у ${successes} из ${candidates.length} тем ` +
      `(${percent.format(successes / candidates.length)}).`;
    baseline.textContent = `Простой отбор по приросту годовой доли при тех же порогах доли и веса: ` +
      `${entry.baselineSuccesses} из ${candidates.length}.`;
    ["prior", "recent", "first", "second"].forEach((column, index) => {
      byId(`validation-${column}`).textContent = `Доля ${entry.year - 1 + index}`;
    });
  }
  validationRows.replaceChildren(...candidates.map(item => {
    const button = element("button", topicName(item.id));
    button.type = "button";
    button.value = item.id;
    button.setAttribute("aria-controls", "validation-detail");
    button.setAttribute("aria-pressed", String(item.id === chosenValidationTopic));
    return analysisRow(button, [item.priorShare, item.recentShare, item.firstYearShare, item.secondYearShare]
      .map(value => precisePercent.format(value)).concat(item.sustained ? "Да" : "Нет"));
  }));
  renderValidationChart();
}

validationRows.addEventListener("click", event => {
  const button = event.target.closest("button");
  if (!button) return;
  chosenValidationTopic = Number(button.value);
  validationRows.querySelector("[aria-pressed=true]")?.setAttribute("aria-pressed", "false");
  button.setAttribute("aria-pressed", "true");
  renderValidationChart();
});
addSelectOptions(validationYear, emergence.years.map(({year}) => [year, year]).reverse());
validationYear.disabled = !emergence.years.length;
validationYear.addEventListener("change", renderValidation);
renderEmergence();
renderValidation();
