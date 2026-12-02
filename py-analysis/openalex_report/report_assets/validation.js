const validationYear = byId("validation-year");
const validationYears = byId("validation-years");
const validationRows = byId("validation-rows");
const validationModes = byId("validation-modes");
const validationChart = new LineChart(byId("validation-chart"));
const validationEntries = new Map(emergence.years.filter(entry => entry.candidates.length)
  .map(entry => [entry.year, entry]));
const validationEarlier = byId("validation-earlier");
const validationLater = byId("validation-later");
let validationMode = "candidates";
let chosenValidationTopic;

function validationCount(items) {
  return items.filter(item => item.sustained).length;
}

function validationSummary(items) {
  return `${validationCount(items)} из ${items.length}`;
}

function renderValidationChart() {
  const entry = validationEntries.get(Number(validationYear.value));
  if (!entry) return;
  const {year} = entry;
  const selected = entry[validationMode].find(item => item.id === chosenValidationTopic);
  const name = topicName(selected.id);
  const periods = [year - 1, year, year + 1, year + 2];
  const shares = [selected.priorShare, selected.recentShare, selected.firstYearShare, selected.secondYearShare];
  byId("validation-chart-title").textContent = name;
  const verdict = byId("validation-verdict");
  verdict.textContent = selected.sustained ? "Доля осталась выше исходной в оба года"
    : "Хотя бы в одном году доля не превысила исходную";
  verdict.classList.toggle("validation-negative", !selected.sustained);
  validationChart.set({
    periods, lines: [{color: "#785e51", dashed: true, values: periods.map(() => selected.priorShare * 100)},
      {name, color: palette[0], values: shares.map(value => 100 * value)}],
    marked: year, bands: [{start: year + 1, end: year + 2, interactive: false}],
    label: `${name} · доля по годам`, percent: true, tickWidth: 48, axisPeriod: String, axisValue: axisPercent,
    pointDetails: index => ({
      title: String(periods[index]),
      rows: [["Доля в CS", precisePercent.format(shares[index])],
        ["Доля до отбора", precisePercent.format(selected.priorShare)]],
      note: periods[index] === year ? "Год отбора." : undefined,
    }),
  });
}

function updateValidationArrows() {
  validationEarlier.disabled = validationYears.scrollLeft < 1;
  validationLater.disabled = validationYears.scrollLeft + validationYears.clientWidth >= validationYears.scrollWidth - 1;
}

function revealValidationYear() {
  const card = validationYears.querySelector("[aria-pressed=true]");
  if (!card || !validationYears.clientWidth) return;
  if (card === validationYears.lastElementChild) {
    validationYears.scrollLeft = validationYears.scrollWidth;
  } else if (card === validationYears.firstElementChild) {
    validationYears.scrollLeft = 0;
  } else {
    const viewport = validationYears.getBoundingClientRect();
    const bounds = card.getBoundingClientRect();
    if (bounds.left < viewport.left) validationYears.scrollLeft += bounds.left - viewport.left;
    else if (bounds.right > viewport.right) validationYears.scrollLeft += bounds.right - viewport.right;
  }
  updateValidationArrows();
}

function openValidationTab() {
  revealValidationYear();
  renderValidationChart();
}

function renderValidation(resetTopic) {
  const year = Number(validationYear.value);
  const entry = validationEntries.get(year);
  const items = entry[validationMode];
  const otherIds = new Set(entry[validationMode === "candidates" ? "reference" : "candidates"].map(item => item.id));
  const swaps = items.filter(item => !otherIds.has(item.id)).length;
  if (resetTopic || !items.some(item => item.id === chosenValidationTopic)) chosenValidationTopic = items[0].id;
  for (const card of validationYears.children) card.setAttribute("aria-pressed", String(Number(card.value) === year));
  for (const mode of validationModes.children) mode.setAttribute("aria-pressed", String(mode.value === validationMode));
  byId("validation-title").textContent = `Отбор на конец ${year} года`;
  byId("validation-swaps").textContent = `Замен в списке: ${swaps}`;
  byId("validation-summary").textContent = `Рост удержали ${validationSummary(items)} тем.`;
  validationRows.replaceChildren(...items.map((item, index) => {
    const button = element("button", topicName(item.id));
    button.type = "button";
    button.value = item.id;
    button.setAttribute("aria-controls", "validation-detail");
    button.setAttribute("aria-pressed", String(item.id === chosenValidationTopic));
    const row = analysisRow(button, [index + 1, item.sustained ? "Да" : "Нет"]);
    if (!otherIds.has(item.id)) {
      const label = validationMode === "candidates" ? "Вошла при учёте организаций" : "Вошла без учёта организаций";
      row.firstElementChild.append(element("span", label, "validation-exclusive"));
    }
    row.lastElementChild.className = item.sustained ? "validation-positive" : "validation-negative";
    return row;
  }));
  byId("validation-table").scrollTop = 0;
  revealValidationYear();
  renderValidationChart();
}

function initValidation() {
  if (!validationEntries.size) {
    byId("validation-total").textContent = "Нет годовых срезов с отобранными темами и двумя полными годами проверки.";
    return;
  }
  byId("validation-year-label").hidden = false;
  byId("validation-timeline").hidden = false;
  byId("validation-results").hidden = false;
  let total = 0, withOrganizations = 0, withoutOrganizations = 0;
  for (const [year, entry] of validationEntries) {
    const card = element("button", undefined, "validation-year-card");
    card.type = "button";
    card.value = year;
    card.append(element("strong", year),
      element("span", `С организациями · ${validationSummary(entry.candidates)}`),
      element("span", `Без организаций · ${validationSummary(entry.reference)}`));
    validationYears.append(card);
    total += entry.candidates.length;
    withOrganizations += validationCount(entry.candidates);
    withoutOrganizations += entry.baselineSuccesses;
  }
  const years = [...validationEntries.keys()].reverse();
  addSelectOptions(validationYear, years.map(year => [year, year]));
  byId("validation-total").textContent =
    `Все срезы · с организациями ${withOrganizations} из ${total} · без организаций ${withoutOrganizations} из ${total}`;
  validationYear.addEventListener("change", () => renderValidation(true));
  validationYears.addEventListener("click", event => {
    const card = event.target.closest("button");
    if (!card) return;
    validationYear.value = card.value;
    renderValidation(true);
  });
  for (const [button, direction] of [[validationEarlier, -1], [validationLater, 1]]) {
    button.addEventListener("click", () => validationYears.scrollBy({left: direction * validationYears.clientWidth}));
  }
  validationYears.addEventListener("scroll", updateValidationArrows);
  new ResizeObserver(updateValidationArrows).observe(validationYears);
  validationModes.addEventListener("click", event => {
    const mode = event.target.closest("button");
    if (!mode) return;
    validationMode = mode.value;
    renderValidation(false);
  });
  validationRows.addEventListener("click", event => {
    const button = event.target.closest("tr")?.querySelector("button");
    if (!button) return;
    chosenValidationTopic = Number(button.value);
    validationRows.querySelector("[aria-pressed=true]")?.setAttribute("aria-pressed", "false");
    button.setAttribute("aria-pressed", "true");
    renderValidationChart();
  });
  renderValidation(true);
}

initValidation();
