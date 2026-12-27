import type { SidebarsConfig } from "@docusaurus/plugin-content-docs";

const sidebar: SidebarsConfig = {
  apisidebar: [
    {
      type: "doc",
      id: "api-reference/rest/warehouse-planning",
    },
    {
      type: "category",
      label: "process-capacities",
      link: {
        type: "doc",
        id: "api-reference/rest/process-capacities",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/register-process-capacity-constraint",
          label: "Register (or upsert) one capacity constraint",
          className: "api-method post",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-effective-process-capacity",
          label: "Get the effective capacity for a process, location and window",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "process-paths",
      link: {
        type: "doc",
        id: "api-reference/rest/process-paths",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/list-process-paths",
          label: "List the ProcessPaths (the ACTIVE process flows)",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-process-path",
          label: "Get the ProcessPath an id resolves to",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-process-path-capacity",
          label: "Get a ProcessPath's normalized, end-to-end capacity",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "capacity-plans",
      link: {
        type: "doc",
        id: "api-reference/rest/capacity-plans",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/list-capacity-plans",
          label: "List the most recent CapacityPlans",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/create-capacity-plan",
          label: "Create a DRAFT CapacityPlan and compute its shortage",
          className: "api-method post",
        },
        {
          type: "doc",
          id: "api-reference/rest/compare-capacity-plans",
          label: "Lay 2 to 5 capacity plan scenarios of one site and window side by side",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-capacity-plan",
          label: "Get a CapacityPlan",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/publish-capacity-plan",
          label: "Publish a DRAFT CapacityPlan",
          className: "api-method post",
        },
      ],
    },
    {
      type: "category",
      label: "station-capacity",
      link: {
        type: "doc",
        id: "api-reference/rest/station-capacity",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/declare-station-standard",
          label: "Declare the throughput of ONE station of a process at a site",
          className: "api-method put",
        },
        {
          type: "doc",
          id: "api-reference/rest/list-station-standards",
          label: "List the declared station standards",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-storage-capacity",
          label: "Storage positions and stations of a site (read model)",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "demand",
      link: {
        type: "doc",
        id: "api-reference/rest/demand",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/get-expected-demand",
          label: "Expected demand of a site over a window (order-management read model)",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "inbound-demand",
      link: {
        type: "doc",
        id: "api-reference/rest/inbound-demand",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/declare-inbound-labour-standard",
          label: "Declare the labour minutes a dock appointment costs at a site for a process path",
          className: "api-method put",
        },
        {
          type: "doc",
          id: "api-reference/rest/list-inbound-labour-standards",
          label: "List the declared inbound labour standards",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-inbound-demand",
          label: "Inbound demand of a site over a window (dock-scheduling read model)",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "observed-capacity",
      link: {
        type: "doc",
        id: "api-reference/rest/observed-capacity",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/get-capacity-plan-variance",
          label: "Planned versus observed throughput of a capacity plan (advisory)",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "workload-forecasts",
      link: {
        type: "doc",
        id: "api-reference/rest/workload-forecasts",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/receive-workload-forecast",
          label: "Receive the workload forecast of a process path at a site",
          className: "api-method put",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-workload-forecast",
          label: "Read the workload forecast of a process path at a site",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "labour-plans",
      link: {
        type: "doc",
        id: "api-reference/rest/labour-plans",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/commit-labour-plan",
          label: "Commit the labour plan of a process path for a shift at a site",
          className: "api-method put",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-labour-plan",
          label: "Read the labour plan of a process path for a shift at a site",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/list-labour-plans",
          label: "List the labour plans of a shift at a site",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "reports",
      link: {
        type: "doc",
        id: "api-reference/rest/reports",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/get-bottleneck-frequency-report",
          label: "How often each bottleneck step (and binding constraint) bound a PUBLISHED plan, by site",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-shortage-trend-report",
          label: "Published plans with shortage and total shortage by site per day",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-plan-throughput-report",
          label: "Plans created vs published per day, and create-to-publish latency by site",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-reports-freshness",
          label: "How far the analytics projection is behind",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "shift-projection",
      link: {
        type: "doc",
        id: "api-reference/rest/shift-projection",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/get-shift-projection",
          label: "Will each process path of a site finish before its cutoffs",
          className: "api-method get",
        },
      ],
    },
  ],
};

export default sidebar.apisidebar;
