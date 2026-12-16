import { useQuery } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { AlertTriangleIcon } from 'lucide-react';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { formatPercent, formatUsdPrecise } from '@/lib/format';
import { m } from '@/paraglide/messages';
import { budgetPercent } from './cost-breakdown';
import { costBudgetsQuery } from '@/queries';

export function BudgetWarnings() {
  const { data, isError } = useQuery(costBudgetsQuery);
  if (isError)
    return (
      <Alert>
        <AlertTriangleIcon />
        <AlertTitle>{m.budget_failed()}</AlertTitle>
      </Alert>
    );
  return data?.budgets.map(
    ({ applicationId, applicationName, monthlyBudgetUsd, spentUsd }) => {
      const percent = budgetPercent(spentUsd, monthlyBudgetUsd);
      if (percent < 80) return null;
      const over = percent >= 100;
      const values = {
        name: applicationName,
        percent: formatPercent(percent),
      };
      return (
        <Alert
          key={applicationId}
          variant={over ? 'destructive' : 'default'}
          className="tabular-nums"
        >
          <AlertTriangleIcon />
          <AlertTitle>
            {over ? m.budget_over(values) : m.budget_near(values)}
          </AlertTitle>
          <AlertDescription>
            {m.budget_spend({
              month: data.month.slice(0, 7),
              spent: formatUsdPrecise(spentUsd),
              budget: formatUsdPrecise(monthlyBudgetUsd),
            })}{' '}
            <Link
              to="/applications/$applicationId"
              params={{ applicationId }}
              hash="capacity"
            >
              {m.budget_edit()}
            </Link>
          </AlertDescription>
        </Alert>
      );
    },
  );
}
