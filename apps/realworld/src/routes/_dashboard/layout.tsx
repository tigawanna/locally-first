import { createFileRoute } from "@tanstack/react-router";
import { useEffect, useState } from "react";

import { Spinner } from "@/components/ui/spinner";
import { ensureAppSettings } from "@/data-access-layer/app-settings";
import type { AppDb } from "@/data-access-layer/collections";

import { DashboardLayout } from "./-components/dashboard-sidebar/DashboardLayout";
import { getDashboardPrimaryRoutes } from "./-components/dashboard-sidebar/dashboard_routes";
import { PendingComponent } from "./-components/shared/Pendng";

export const Route = createFileRoute("/_dashboard")({
  component: DashboardShell,
  pendingComponent: PendingComponent,
});

function DashboardShell() {
  const [database, setDatabase] = useState<AppDb | null>(null);

  useEffect(() => {
    void ensureAppSettings().then(setDatabase);
  }, []);

  if (!database) {
    return (
      <div className="flex min-h-svh items-center justify-center">
        <Spinner className="size-8" />
      </div>
    );
  }

  return <DashboardLayout sidebarRoutes={getDashboardPrimaryRoutes()} sidebarLabel="Menu" />;
}
