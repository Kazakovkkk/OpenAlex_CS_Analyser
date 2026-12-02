const geographyTopic = byId("geography-topic");
const geographyTopics = data.emergence.current?.candidates ?? [];
const geographyChart = new LineChart(byId("geography-chart"));
const regionNames = new Intl.DisplayNames("ru", {type: "region", fallback: "code"});
const countryName = code => regionNames.of(code);

function renderGeographyChart() {
  const result = data.geography.topics[geographyTopic.value];
  if (!result?.ready || result.firstArrival === null) return;
  const {arrivals, firstArrival, start, through} = result;
  const entries = new Map();
  for (const item of arrivals) {
    if (item.status === "pending") continue;
    if (!entries.has(item.period)) entries.set(item.period, []);
    entries.get(item.period).push(item.code);
  }
  // Focus the chart on the interval with observed arrivals and retain one preceding quarter.
  const from = Math.max(start, firstArrival - 1);
  const periods = Array.from({length: through - from + 1}, (_, index) => from + index);
  let count = 0;
  const entered = periods.map(period => entries.get(period) ?? []);
  const counts = entered.map(countries => count += countries.length);
  const name = topicName(geographyTopic.value);
  byId("geography-range").textContent = `${quarterlyLabel(from)} — ${quarterlyLabel(through)}`;
  geographyChart.set({
    periods, lines: [{
      name, color: palette[0], values: counts, step: true, highlight: entered.map(countries => countries.length > 0),
    }],
    label: `${name} · накопленное число стран`,
    integer: true, tickWidth: 75, axisPeriod: quarterlyLabel, axisValue: axisNumber,
    pointDetails: index => ({
      title: quarterlyLabel(periods[index]),
      rows: [["Всего стран", number.format(counts[index])],
        ["Вошли в этом квартале", number.format(entered[index].length)],
        ...entered[index].map(code => [countryName(code), `+${periods[index] - firstArrival} кв.`])],
    }),
  });
}

function renderEarlyOrganizations(institutions, firstArrival) {
  byId("geography-organizations").hidden = !institutions.length;
  if (!institutions.length) return;
  byId("geography-institution-title").textContent =
    `Суммарный тематический вес · ${quarterlyLabel(firstArrival)} — ${quarterlyLabel(firstArrival + 1)}`;
  byId("geography-bars").replaceChildren(...institutions.map(item => {
    const bar = element("li");
    const label = element("div", undefined, "geography-bar-label");
    label.append(element("span", item.name || `Организация I${item.id}`), element("strong", number.format(item.weight)));
    const track = element("div", undefined, "geography-bar-track");
    track.setAttribute("aria-hidden", "true");
    const fill = element("span");
    fill.style.width = `${100 * item.weight / institutions[0].weight}%`;
    track.append(fill);
    bar.append(label, track);
    return bar;
  }));
}

function renderGeography() {
  const result = data.geography.topics[geographyTopic.value];
  const summary = byId("geography-summary");
  byId("geography-results").hidden = !result?.ready;
  summary.hidden = Boolean(result?.ready);
  if (!result?.ready) {
    summary.textContent = geographyTopics.length
      ? "Для этой темы нужна историческая загрузка географии из снимка и обновление результатов анализа."
      : "В текущем снимке нет отобранных тем для анализа географии.";
    return;
  }
  const {arrivals, institutions, firstArrival, coverage, through} = result;
  const confirmed = arrivals.filter(item => item.status !== "pending");
  const pending = arrivals.filter(item => item.status === "pending");
  const hasArrivals = confirmed.length > 0;
  const latest = coverage.at(-1);
  byId("geography-no-arrivals").hidden = hasArrivals;
  byId("geography-diffusion").hidden = !hasArrivals;
  byId("geography-panels").hidden = !hasArrivals;
  const earliest = confirmed.filter(item => item.period === firstArrival).map(item => countryName(item.code));
  const duration = confirmed.length >= 10 ? `${confirmed[9].period - confirmed[1].period} кв.` : "10 стран ещё не достигнуто";
  const indicators = hasArrivals ? [
    ["Первый наблюдаемый вход", quarterlyLabel(firstArrival)],
    ["Страны с первым входом", earliest.join(", ")],
    ["Стран с подтверждённым входом", number.format(confirmed.length)],
    ["От 2 до 10 стран", duration],
  ] : [
    ["Последний квартал с публикациями", quarterlyLabel(latest.period)],
    ["Тематический вес за квартал", number.format(latest.total)],
    ["Вес с известной страной", fraction(latest.country)],
    ["Вес с известной организацией", fraction(latest.institution)],
  ];
  byId("geography-indicators").replaceChildren(...indicators.map(([label, value]) => {
    const field = element("div");
    field.append(element("dt", label), element("dd", value));
    return field;
  }));

  const threshold = data.geography.threshold;
  byId("geography-method").textContent = hasArrivals
    ? `Вход страны отмечается первым из двух кварталов подряд с тематическим весом от ${threshold}. ` +
      "Вес работы делится поровну между её уникальными странами. Наведите на ступень графика, чтобы увидеть страны."
    : `На дату среза ни одна страна не набрала тематический вес от ${threshold} в каждом из двух кварталов подряд.`;

  byId("geography-arrivals").hidden = !hasArrivals;
  byId("geography-countries").hidden = !hasArrivals;
  byId("geography-country-rows").replaceChildren(...confirmed.map(item => {
    const row = analysisRow(countryName(item.code), [
      quarterlyLabel(item.period), `+${item.period - firstArrival} кв.`,
      `${number.format(item.weight)} / ${number.format(item.nextWeight)}`,
    ]);
    if (item.status === "ongoing") {
      row.firstElementChild.append(element("span", "Уже активна в начале ряда", "geography-country-status"));
    }
    return row;
  }));
  const pendingNotice = byId("geography-pending");
  pendingNotice.hidden = !pending.length;
  if (pending.length) {
    const countries = pending.map(item => `${countryName(item.code)} (${number.format(item.weight)})`).join(", ");
    pendingNotice.textContent = `Достигли порога в ${quarterlyLabel(through)} и ждут подтверждения · ${countries}.`;
  }
  renderEarlyOrganizations(institutions, firstArrival);
  byId("geography-coverage-rows").replaceChildren(...[...coverage].reverse().map(item => analysisRow(quarterlyLabel(item.period), [
    number.format(item.total), fraction(item.country), fraction(item.institution),
  ])));
  renderGeographyChart();
}

addSelectOptions(geographyTopic, geographyTopics.map(item => [item.id, topicName(item.id)]));
geographyTopic.disabled = !geographyTopics.length;
geographyTopic.addEventListener("change", renderGeography);
renderGeography();
