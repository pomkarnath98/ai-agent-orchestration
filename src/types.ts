export type AgentRecord = {
  id?: string;
  name: string;
  type: string;
  capabilities: any;
  resources?: any;
  endpoint?: string;
};

export type Workflow = {
  id?: string;
  name: string;
  dag: any;
};
