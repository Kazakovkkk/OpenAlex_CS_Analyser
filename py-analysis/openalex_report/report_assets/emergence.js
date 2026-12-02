const emergence = data.emergence;
const topicName = id => emergence.topicNames[id] ?? `Тема ${id}`;
const precisePercent = new Intl.NumberFormat("ru-RU", {style: "percent", maximumFractionDigits: 4});
const percentagePoints = new Intl.NumberFormat("ru-RU", {signDisplay: "exceptZero", maximumFractionDigits: 4});
function analysisRow(heading, values) {
  const row = element("tr");
  const headingCell = element("th");
  headingCell.scope = "row";
  headingCell.append(heading);
  row.append(headingCell, ...values.map(value => element("td", value)));
  return row;
}

const shareIncrease = item => item.recentShare - item.priorShare;

const emergenceRows = byId("emergence-rows");
const emergenceGroup = byId("emergence-group");
const emergenceChart = new LineChart(byId("emergence-chart"));

function organizationChange(org) {
  return org?.comparable ? `${number.format(org.priorCount)} → ${number.format(org.recentCount)}` : "Мало данных";
}

function renderEmergenceDetail(item, end) {
  const panel = byId("emergence-detail");
  panel.hidden = !item;
  if (!item) return;
  const name = topicName(item.id);
  const org = item.organizations;
  byId("emergence-topic-title").textContent = name;
  const fields = [
    ["Доля в CS", `${precisePercent.format(item.priorShare)} → ${precisePercent.format(item.recentShare)}`],
    ["Кварталов роста", `${item.growingQuarters} из 4`],
    ["Свежесть за восемь кварталов", precisePercent.format(item.freshness)],
    ["Прежний максимум доли", item.pastShare === null ? "Нет окна с достаточным весом" : precisePercent.format(item.pastShare)],
    ["Активные организации", organizationChange(org)],
    ["Покрытие организациями", org ? `${percent.format(org.priorCoverage)} → ${percent.format(org.recentCoverage)}` : "Нет данных"],
  ];
  byId("emergence-signals").replaceChildren(...fields.map(([label, value]) => {
    const field = element("div");
    field.append(element("dt", label), element("dd", value));
    return field;
  }));
  const periods = Array.from({length: 8}, (_, index) => end - 7 + index);
  const highlight = item.quarterShares.map((share, index) => index >= 4 && share > item.quarterShares[index - 4]);
  emergenceChart.set({
    periods, lines: [{name, color: palette[0], values: item.quarterShares.map(value => 100 * value), highlight}],
    bands: [{start: end - 3, end, interactive: false}], label: `${name} · доля по кварталам`,
    percent: true, tickWidth: 61, axisPeriod: quarterlyLabel, axisValue: axisPercent,
    pointDetails: index => ({
      title: quarterlyLabel(periods[index]),
      rows: [["Доля в CS", precisePercent.format(item.quarterShares[index])],
        ["Вес темы", number.format(item.quarterWeights[index])]],
      note: highlight[index] ? "Доля выше того же квартала годом ранее." : undefined,
    }),
  });
}

function renderEmergence() {
  const {current, maxPriorShare, minRecentWeight, minGrowingQuarters, minOrganizationWeight,
    minOrganizationCoverage, maxCoverageGap} = emergence;
  byId("emergence-method").textContent = `Сравниваем два окна по четыре квартала. Исходная доля — до ${precisePercent.format(maxPriorShare)}, ` +
    `вес в окне отбора — от ${number.format(minRecentWeight)}. Требуем роста доли за всё окно и хотя бы в ${minGrowingQuarters} из 4 кварталов год к году. ` +
    `Если доля в более раннем окне с таким же минимальным весом уже достигала нынешней, это возвращение интереса. ` +
    `Рейтинг зарождающихся тем учитывает прирост доли, свежесть и рост числа активных организаций. ` +
    `Активная организация набрала от ${number.format(minOrganizationWeight)} единиц веса за окно. Для сравнения нужно покрытие от ${percent.format(minOrganizationCoverage)} ` +
    `в каждом окне при разнице до ${number.format(100 * maxCoverageGap)} п. п. Предварительный квартал исключён.`;
  if (!current) {
    byId("emergence-summary").textContent = "Для отбора нужны данные CS за восемь кварталов подряд.";
    return;
  }
  const {end} = current;
  byId("emergence-window").textContent = `${quarterlyLabel(end - 7)} — ${quarterlyLabel(end)}`;
  byId("emergence-controls").hidden = false;
  const table = byId("emergence-table");
  const heading = key => table.querySelector(`button[data-sort="${key}"]`).closest("th");
  let items, selected, sortKey, ascending;

  function showRows() {
    table.querySelector("[aria-sort]")?.removeAttribute("aria-sort");
    heading(sortKey).setAttribute("aria-sort", ascending ? "ascending" : "descending");
    const value = sortKey === "increase" ? shareIncrease : item => item[sortKey];
    const compare = sortKey === "name" ? (a, b) => nameOrder.compare(topicName(a.id), topicName(b.id))
      : (a, b) => value(a) - value(b);
    const sorted = [...items].sort((a, b) => ascending ? compare(a, b) : compare(b, a));
    emergenceRows.replaceChildren(...sorted.map(item => {
      const button = element("button", topicName(item.id));
      button.type = "button";
      button.value = item.id;
      button.setAttribute("aria-controls", "emergence-detail");
      button.setAttribute("aria-pressed", String(item.id === selected?.id));
      const row = analysisRow(button, [
        item.rank, precisePercent.format(item.priorShare), precisePercent.format(item.recentShare),
        percentagePoints.format(100 * shareIncrease(item)), number.format(item.recentWeight),
        `${item.growingQuarters} из 4`, precisePercent.format(item.freshness), organizationChange(item.organizations),
      ]);
      row.dataset.topic = item.id;
      return row;
    }));
  }

  function showGroup() {
    items = current[emergenceGroup.value].map((item, index) => ({...item, rank: index + 1}));
    selected = items[0];
    sortKey = "rank";
    ascending = true;
    byId("emergence-summary").textContent = items.length ? `Отобрано тем: ${items.length}. Выберите тему, чтобы посмотреть график.`
      : "В этой группе нет тем.";
    table.hidden = !items.length;
    showRows();
    renderEmergenceDetail(selected, end);
    table.scrollTop = 0;
  }

  emergenceGroup.addEventListener("change", showGroup);
  emergenceRows.addEventListener("click", event => {
    const row = event.target.closest("tr[data-topic]");
    if (!row) return;
    selected = items.find(item => item.id === Number(row.dataset.topic));
    emergenceRows.querySelector("[aria-pressed=true]")?.setAttribute("aria-pressed", "false");
    row.querySelector("button").setAttribute("aria-pressed", "true");
    renderEmergenceDetail(selected, end);
  });
  table.querySelector("thead").addEventListener("click", event => {
    const button = event.target.closest("button[data-sort]");
    if (!button) return;
    const key = button.dataset.sort;
    ascending = key === sortKey ? !ascending : key === "name" || key === "rank";
    sortKey = key;
    showRows();
    table.scrollTop = 0;
  });
  showGroup();
}

renderEmergence();
