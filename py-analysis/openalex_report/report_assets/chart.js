"use strict";

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function chartScale(values, percent, integer) {
  const maximum = values.reduce((largest, value) => Math.max(largest, value ?? 0), 0) || 1;
  const power = 10 ** Math.floor(Math.log10(maximum / 5));
  const interval = power * [1, 2, 2.5, 5, 10].find(unit => unit * power >= maximum / 5);
  const step = integer ? Math.max(1, Math.ceil(interval)) : interval;
  const bound = Math.ceil(maximum / step) * step;
  return {bound: percent ? Math.min(100, bound) : bound, step};
}

class LineChart {
  constructor(host) {
    this.host = host;
    this.canvas = element("canvas");
    this.canvas.tabIndex = 0;
    this.tooltip = element("div", undefined, "tooltip");
    this.tooltip.id = host.id + "-tooltip";
    this.tooltip.setAttribute("role", "status");
    this.empty = element("div", undefined, "chart-empty");
    this.tooltip.hidden = this.empty.hidden = true;
    host.append(this.canvas, this.empty, this.tooltip);
    this.canvas.setAttribute("aria-describedby", this.tooltip.id);
    this.context = this.canvas.getContext("2d");
    this.bands = [];
    this.keyboardIndex = -1;
    this.pinned = null;
    this.observer = new ResizeObserver(() => this.draw());
    this.observer.observe(host);
    this.canvas.addEventListener("pointermove", event => {
      if (!this.pinned) this.inspect(event);
    });
    this.canvas.addEventListener("pointerleave", () => this.hide());
    this.canvas.addEventListener("click", event => {
      if (this.pinned) this.clear();
      else if (this.inspect(event)) this.pinned = this.canvas;
    });
    this.canvas.addEventListener("blur", () => this.hide());
    host.addEventListener("keydown", event => {
      if (event.key === "Escape") {
        this.clear();
        return;
      }
      if (event.target !== this.canvas || !this.layout || !["ArrowLeft", "ArrowRight"].includes(event.key)) return;
      event.preventDefault();
      this.clear();
      const next = this.keyboardIndex + (event.key === "ArrowLeft" ? -1 : 1);
      this.keyboardIndex = Math.max(0, Math.min(this.spec.periods.length - 1, next));
      this.inspectPoint(this.keyboardIndex, this.layout.top);
    });
  }

  set(spec) {
    this.spec = spec;
    this.keyboardIndex = -1;
    this.clear();
    this.draw();
  }

  draw() {
    if (!this.spec || !this.host.clientWidth) return;
    const spec = this.spec;
    const {clientWidth: width, clientHeight: height} = this.host;
    const dpr = window.devicePixelRatio || 1;
    this.canvas.width = Math.round(width * dpr);
    this.canvas.height = Math.round(height * dpr);
    const ctx = this.context;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    this.bands.forEach(button => button.remove());
    this.bands = [];
    this.clear();
    this.layout = null;
    this.empty.hidden = Boolean(spec.periods.length && spec.lines.length);
    this.empty.textContent = spec.empty;
    this.canvas.tabIndex = this.empty.hidden ? 0 : -1;
    this.canvas.setAttribute("aria-label", spec.label + ". Стрелки влево и вправо перемещают по периодам.");
    if (!this.empty.hidden) return;

    const left = width < 410 ? 54 : 66;
    const right = width - 16;
    const top = 20;
    const bottom = height - 41;
    const periodWidth = (right - left) / spec.periods.length;
    const x = index => left + periodWidth * (index + 0.5);
    const {bound, step} = chartScale(spec.lines.flatMap(line => line.values), spec.percent, spec.integer);
    const y = value => bottom - (bottom - top) * value / bound;
    this.layout = {left, right, top, bottom, periodWidth, x, y};

    ctx.font = "12px Segoe UI, system-ui, sans-serif";
    ctx.textBaseline = "middle";
    ctx.textAlign = "right";
    for (let tick = 0; tick <= bound + step / 100; tick += step) {
      ctx.strokeStyle = tick === 0 ? "#c7c9db" : "#e5e5f0";
      ctx.beginPath();
      ctx.moveTo(left, y(tick));
      ctx.lineTo(right, y(tick));
      ctx.stroke();
      ctx.fillStyle = "#595f75";
      ctx.fillText(spec.axisValue(tick), left - 7, y(tick));
    }

    const tickCount = Math.min(spec.periods.length, Math.max(2, Math.floor((right - left) / spec.tickWidth)));
    const markedIndex = spec.periods.indexOf(spec.marked);
    ctx.textAlign = "center";
    for (let tick = 0; tick < tickCount; tick++) {
      const index = Math.round(tick * (spec.periods.length - 1) / Math.max(1, tickCount - 1));
      const label = spec.axisPeriod(spec.periods[index]);
      const halfWidth = ctx.measureText(label).width / 2 + 3;
      ctx.fillStyle = index === markedIndex ? "#5143b3" : "#595f75";
      ctx.fillText(label, Math.min(x(index), width - halfWidth), bottom + 17);
    }

    for (const band of spec.bands ?? []) {
      const start = spec.periods.indexOf(band.start);
      const end = spec.periods.indexOf(band.end);
      if (start < 0 || end < 0) continue;
      const bandLeft = x(start) - periodWidth / 2;
      const bandWidth = (end - start + 1) * periodWidth;
      ctx.fillStyle = "#e9e0fa";
      ctx.fillRect(bandLeft, top, bandWidth, bottom - top);
      ctx.strokeStyle = "#b9a7df";
      ctx.strokeRect(bandLeft + 0.5, top + 0.5, Math.max(0, bandWidth - 1), bottom - top - 1);
      if (band.interactive !== false) this.addBand(band, bandLeft, bandWidth, top, bottom);
    }

    if (markedIndex >= 0) {
      ctx.setLineDash([3, 4]);
      ctx.strokeStyle = "#8174b9";
      ctx.beginPath();
      ctx.moveTo(x(markedIndex), top);
      ctx.lineTo(x(markedIndex), bottom);
      ctx.stroke();
      ctx.setLineDash([]);
    }

    for (const line of spec.lines) {
      ctx.setLineDash(line.dashed ? [6, 5] : []);
      ctx.strokeStyle = ctx.fillStyle = line.color;
      ctx.lineWidth = line.dashed ? 1.5 : 2.3;
      ctx.lineJoin = "round";
      ctx.beginPath();
      let connected = false;
      line.values.forEach((value, index) => {
        if (value === null) connected = false;
        else {
          if (connected) {
            if (line.step) ctx.lineTo(x(index), y(line.values[index - 1]));
            ctx.lineTo(x(index), y(value));
          } else ctx.moveTo(x(index), y(value));
          connected = true;
        }
      });
      ctx.stroke();
      if (line.dashed && line.values.length === 1) {
        ctx.beginPath();
        ctx.moveTo(left, y(line.values[0]));
        ctx.lineTo(right, y(line.values[0]));
        ctx.stroke();
      }
      if (line.dashed) continue;
      line.values.forEach((value, index) => {
        const isolated = line.values[index - 1] == null && line.values[index + 1] == null;
        if (value === null || (line.step && !line.highlight?.[index]) ||
            (!line.step && !isolated && line.values.length > 36 && (spec.percent || value !== 0))) return;
        ctx.beginPath();
        ctx.fillStyle = line.highlight?.[index] ? "#157c67" : line.color;
        ctx.arc(x(index), y(value), line.highlight?.[index] ? 4.5 : 2.6, 0, Math.PI * 2);
        ctx.fill();
      });
    }
    ctx.setLineDash([]);
  }

  addBand(band, left, width, top, bottom) {
    const button = element("button", undefined, "chart-band");
    button.type = "button";
    button.setAttribute("aria-label", band.title);
    button.setAttribute("aria-pressed", "false");
    button.setAttribute("aria-describedby", this.tooltip.id);
    Object.assign(button.style, {left: left + "px", top: top + "px", width: width + "px", height: bottom - top + "px"});
    const show = () => this.show(band, left + width / 2, top);
    button.addEventListener("pointerenter", () => { if (!this.pinned) show(); });
    button.addEventListener("pointerleave", () => this.hide());
    button.addEventListener("focus", () => { if (!this.pinned) show(); });
    button.addEventListener("blur", () => this.hide());
    button.addEventListener("click", () => {
      const wasPinned = this.pinned === button;
      this.clear();
      if (!wasPinned) {
        this.pinned = button;
        button.setAttribute("aria-pressed", "true");
        show();
      }
    });
    this.host.append(button);
    this.bands.push(button);
  }

  inspect(event) {
    if (!this.layout) return false;
    const rect = this.canvas.getBoundingClientRect();
    const {left, right, top, bottom, periodWidth} = this.layout;
    const x = event.clientX - rect.left;
    const y = event.clientY - rect.top;
    if (x < left || x >= right || y < top || y > bottom) {
      this.hide();
      return false;
    }
    this.inspectPoint(Math.floor((x - left) / periodWidth), y);
    return true;
  }

  inspectPoint(index, pointerY) {
    const {x, y} = this.layout;
    const candidates = this.spec.lines.filter(line => !line.dashed);
    const distance = line => line.values[index] === null ? Infinity : Math.abs(y(line.values[index]) - pointerY);
    const line = candidates.reduce((best, candidate) => distance(candidate) < distance(best) ? candidate : best);
    this.show(this.spec.pointDetails(index, line), x(index), pointerY);
  }

  show(details, x, y) {
    this.tooltip.replaceChildren(element("strong", details.title));
    const list = element("dl");
    details.rows.forEach(([label, value]) => list.append(element("dt", label), element("dd", value)));
    this.tooltip.append(list);
    if (details.note) this.tooltip.append(element("p", details.note));
    this.tooltip.hidden = false;
    const {offsetWidth: width, offsetHeight: height} = this.tooltip;
    this.tooltip.style.left = Math.max(6, Math.min(x + 12, this.host.clientWidth - width - 6)) + "px";
    this.tooltip.style.top = Math.max(6, Math.min(y + 12, this.host.clientHeight - height - 6)) + "px";
  }

  hide() {
    if (!this.pinned) this.tooltip.hidden = true;
  }

  clear() {
    if (this.pinned?.classList.contains("chart-band")) this.pinned.setAttribute("aria-pressed", "false");
    this.pinned = null;
    this.hide();
  }
}
