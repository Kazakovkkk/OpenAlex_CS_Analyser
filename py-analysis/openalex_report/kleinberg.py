from math import inf, isfinite, lgamma, log, log1p


def validate_parameters(s: float, gamma: float) -> None:
    if not isfinite(s) or not isfinite(gamma) or s <= 1 or gamma < 0:
        raise ValueError("Параметры Клейнберга должны удовлетворять s > 1 и gamma ≥ 0")


def burst_states(observations: list[tuple[int, int]], p0: float, s: float, gamma: float) -> list[int]:
    """Find the lowest-cost state per observation, starting at the background level."""
    if not observations or p0 in (0, 1):
        return [0] * len(observations)

    probabilities = [p0]
    while probabilities[-1] * s <= 1:
        probabilities.append(probabilities[-1] * s)

    penalty = gamma * log(len(observations))
    levels = range(len(probabilities))
    costs = [0.0] + [inf] * (len(levels) - 1)
    backtrack = []
    for count, successes in observations:
        failures = count - successes
        log_combinations = lgamma(count + 1) - lgamma(successes + 1) - lgamma(failures + 1)
        # Moving down is free. Moving up adds the same penalty for each level crossed.
        best_from_above = [0] * len(levels)
        above = levels[-1]
        for level in reversed(levels):
            above = min((costs[level], level), (costs[above], above))[1]
            best_from_above[level] = above

        next_costs = []
        predecessors = []
        below = 0
        for level, probability in enumerate(probabilities):
            below = min((costs[level] - penalty * level, level),
                        (costs[below] - penalty * below, below))[1]
            above = best_from_above[level]
            transition, previous = min((costs[below] + penalty * (level - below), below),
                                       (costs[above], above))
            if probability == 1:
                likelihood_cost = inf if failures else 0.0
            else:
                likelihood_cost = -(log_combinations + successes * log(probability) + failures * log1p(-probability))
            next_costs.append(transition + likelihood_cost)
            predecessors.append(previous)
        costs = next_costs
        backtrack.append(predecessors)

    level = min(levels, key=costs.__getitem__)
    path = []
    for predecessors in reversed(backtrack):
        path.append(level)
        level = predecessors[level]
    return path[::-1]
