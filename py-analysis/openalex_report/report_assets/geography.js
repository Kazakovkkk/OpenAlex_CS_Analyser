const geographyTopic = byId("geography-topic");
const geographyTopics = data.emergence.current?.candidates ?? [];
const regionNames = new Intl.DisplayNames("ru", {type: "region", fallback: "code"});
const geographyStatuses = {ongoing: "Уже активна в начале ряда", confirmed: "Подтверждена", pending: "Ожидает подтверждения"};

function renderGeography() {
  const result = data.geography.topics[geographyTopic.value];
  const summary = byId("geography-summary");
  byId("geography-results").hidden = !result?.ready;
  if (!result?.ready) {
    summary.textContent = geographyTopics.length
      ? "Для этой темы нужна историческая загрузка географии из снимка и обновление результатов анализа."
      : "В текущем снимке нет отобранных тем для анализа географии.";
    return;
  }
  const {arrivals, institutions, firstArrival, coverage, start, through} = result;
  const reverseCoverage = [...coverage].reverse();
  const recent = reverseCoverage[0];
  summary.textContent = `${quarterlyLabel(start)} — ${quarterlyLabel(through)}. Последний квартал с публикациями: ` +
    `${quarterlyLabel(recent.period)}, страны известны для ${fraction(recent.country)} веса, организации — для ${fraction(recent.institution)}.`;
  const method = `Вес работы распределён между уникальными странами авторов. Устойчивая активность — вес от ${data.geography.threshold} два квартала подряд. ` +
    `Задержка отсчитывается от первого такого квартала, наблюдаемого в данных любой страны.`;
  byId("geography-method").textContent = arrivals.length ? method : `${method} Стран, достигших порога, нет.`;
  byId("geography-countries").hidden = !arrivals.length;
  byId("geography-country-rows").replaceChildren(...arrivals.map(item => analysisRow(regionNames.of(item.code), [
    quarterlyLabel(item.period), firstArrival === null || item.status === "pending" ? "—" : String(item.period - firstArrival),
    `${number.format(item.weight)} / ${item.nextWeight === null ? "—" : number.format(item.nextWeight)}`,
    geographyStatuses[item.status],
  ])));
  byId("geography-organizations").hidden = !institutions.length;
  if (institutions.length) {
    byId("geography-institution-title").textContent = `Организации · ${quarterlyLabel(firstArrival)} — ${quarterlyLabel(firstArrival + 1)}`;
    byId("geography-institution-rows").replaceChildren(...institutions.map(item => analysisRow(
      item.name || `Организация I${item.id}`, [number.format(item.weight)],
    )));
  }
  byId("geography-coverage-rows").replaceChildren(...reverseCoverage.map(item => analysisRow(quarterlyLabel(item.period), [
    number.format(item.total), fraction(item.country), fraction(item.institution),
  ])));
}

addSelectOptions(geographyTopic, geographyTopics.map(item => [item.id, topicName(item.id)]));
geographyTopic.disabled = !geographyTopics.length;
geographyTopic.addEventListener("change", renderGeography);
renderGeography();
