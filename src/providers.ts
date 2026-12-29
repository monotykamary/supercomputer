// Provider factory: constructs the active ComputeProvider (GCP primary/default, Instabox optional secondary).

import {type GcpConfig, resolveProvider, type UserConfig} from './config.ts'
import {createGcpProvider} from './gcp.ts'
import {createInstaboxProvider} from './instabox.ts'
import type {Config} from './jobs.ts'
import type {ComputeProvider, ProviderName} from './provider.ts'

export function makeProvider(o: {
  provider?: ProviderName
  cliProvider?: string
  cliGcp?: Partial<GcpConfig>
  batchProvider?: ProviderName
  batchGcp?: Partial<GcpConfig>
  repoCfg?: Config
  userCfg?: UserConfig
  requireProject?: boolean
} = {}): ComputeProvider {
  const name =
    o.provider ??
    resolveProvider({
      cliProvider: o.cliProvider,
      cliGcp: o.cliGcp,
      batchProvider: o.batchProvider,
      repoProvider: o.repoCfg?.provider,
      repoHasGcp: Boolean(o.repoCfg?.gcp),
      userCfg: o.userCfg,
    })
  if (name === 'instabox') return createInstaboxProvider()
  const mergedCli: Partial<GcpConfig> = {...o.batchGcp, ...o.cliGcp}
  return createGcpProvider({cli: mergedCli, repoGcp: o.repoCfg?.gcp, requireProject: o.requireProject})
}
