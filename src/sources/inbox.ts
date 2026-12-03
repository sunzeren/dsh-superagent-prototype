/** Inbox Source: turns request files dropped in a local directory into Triggers and writes each Thread's replies back as Markdown files. */
import { appendFile, mkdir, readdir, readFile, rename, stat } from 'node:fs/promises'
import { join } from 'node:path'
import type { Context } from '@deepseek-ai/cordis'
import { z } from 'zod'
import { key, type OutboundMessage, type Trigger } from '../core/index.ts'
import { pause } from './poll.ts'
import { sourceContext, type SourceContext } from './host.ts'
import type { SourceChannel, SourceKind } from './kind.ts'

export const SOURCE = 'inbox'
/** One request file: who asks, what they ask for, and an optional Thread id so follow-ups land together. */
const RequestSchema = z.object({
  from: z.string().trim().min(1).max(200),
  text: z.string().trim().min(1),
  thread: z.string().trim().min(1).max(200).optional(),
  url: z.string().trim().url().optional(),
  /** Absolute path of a local git repository; the Executor then works in a git worktree of it instead of a blank directory. */
  repo: z.string().trim().min(1).optional(),
  /** Base branch or commit of that worktree, `HEAD` by default. */
  branch: z.string().trim().min(1).max(200).optional(),
}).strict()
export type InboxRequest = z.infer<typeof RequestSchema>
const InboxConfigSchema = z.object({
  /** Absolute directory that receives request files; created on the first poll. */
  directory: z.string().trim().default(''),
  /** Absolute directory that receives reply files, one Markdown file per Thread. */
  replyDirectory: z.string().trim().default(''),
  pollSeconds: z.number().int().min(1).max(3600).default(10),
  failuresBeforeError: z.number().int().min(1).max(20).default(3),
}).strict()
export type InboxConfig = z.infer<typeof InboxConfigSchema>
/** Keeps a Thread id usable as a file name. */
const safeName = (value: string): string => value.replace(/[^A-Za-z0-9._-]+/g, '_').replace(/^\.+/, '_') || 'thread'
/** Reply adapter: appends one marked block per message so a retried message is not written twice. */
const channel: SourceChannel<InboxConfig> = {
  async send(_host, message: OutboundMessage): Promise<'sent'> {
    const directory = message.channel.address.directory ?? ''
    if (!directory) throw new Error('The inbox reply directory is not configured')
    const file = join(directory, `${safeName(message.channel.thread)}.md`)
    const marker = `<!-- dsh-superagent:${message.id} -->`
    await mkdir(directory, { recursive: true })
    const existing = await readFile(file, 'utf8').catch(() => '')
    if (existing.includes(marker)) return 'sent'
    await appendFile(file, `${marker}\n\n### ${new Date().toISOString()} · ${message.kind}\n\n${message.text}\n\n`)
    return 'sent'
  },
  link: () => ({ url: '', label: { zh: '收件箱回复', en: 'Inbox reply' } }),
}
export const inboxKind: SourceKind<InboxConfig> = {
  kind: SOURCE,
  title: { zh: '收件箱', en: 'Inbox' },
  description: { zh: '把目录里的请求文件转成工单，并把每个线程的回复写成 Markdown 文件。',
    en: 'Turns request files dropped in a directory into tickets, and writes each Thread\'s replies back as Markdown files.' },
  schema: InboxConfigSchema,
  fields: [
    { key: 'directory', type: 'text', label: { zh: '收件箱目录', en: 'Inbox directory' },
      hint: { zh: '绝对路径。往这里放一个 JSON 文件（from、text、可选 thread）就会生成一张工单；处理后移入 processed/，无法解析的移入 rejected/。',
        en: 'An absolute path. Drop one JSON file here (from, text, optional thread) to start a ticket; processed files move to processed/, unreadable ones to rejected/.' } },
    { key: 'replyDirectory', type: 'text', label: { zh: '回复目录', en: 'Reply directory' },
      hint: { zh: '绝对路径。每个线程一个 <thread>.md，工单的确认、回复与结论都追加在里面。',
        en: 'An absolute path. One <thread>.md per Thread, where acknowledgements, replies and results are appended.' } },
    { key: 'pollSeconds', type: 'number', min: 1, max: 3600, advanced: true, label: { zh: '轮询间隔（秒）', en: 'Poll interval (seconds)' } },
    { key: 'failuresBeforeError', type: 'number', min: 1, max: 20, advanced: true, label: { zh: '连续失败多少次后报错', en: 'Failed polls before reporting an error' } },
  ],
  health: [SOURCE],
  channel,
  environment: {
    variables: [
      { key: 'DSH_SUPERAGENT_INBOX_REPO', description: { zh: '这个工单要改的本地 git 仓库绝对路径；不是本地仓库工单时为空',
        en: 'Absolute path of the local git repository this ticket changes; empty when the ticket names none' } },
      { key: 'DSH_SUPERAGENT_INBOX_BRANCH', description: { zh: '工作区拉取时用的基线分支或提交；为空时用 HEAD',
        en: 'Base branch or commit the worktree starts from; empty means HEAD' } },
    ],
    values: ({ trigger }) => {
      const meta = trigger?.threads[0]?.source === SOURCE ? trigger.meta : undefined
      return { DSH_SUPERAGENT_INBOX_REPO: String(meta?.repo ?? ''), DSH_SUPERAGENT_INBOX_BRANCH: String(meta?.branch ?? '') }
    },
  },
  policy: {
    schema: z.object({ allowed: z.array(z.object({ id: z.string().trim().min(1).max(200) }).strict()).default([]) }).strict(),
    fields: [{ key: 'allowed', type: 'rows', label: { zh: '可以投递需求的人', en: 'People who may drop requests' },
      columns: [{ key: 'id', type: 'text', label: { zh: '投递人', en: 'Sender' }, pattern: '[A-Za-z0-9._@\\-]+' }] }],
    explicit: { zh: '名单里的人往收件箱投递了一个请求。', en: 'A person on the list dropped a request in the inbox.' },
    unnamed: { person: { zh: '未命名投递人', en: 'Unnamed sender' }, bot: { zh: '机器人', en: 'Bot' } },
  },
}
export const name = 'dsh-superagent-inbox'
export const inject = ['orchestrator']
export function apply(ctx: Context): void {
  ctx.effect(() => ctx.orchestrator.sources.register(inboxKind), 'inbox: source kind')
  ctx.effect(() => {
    const source = sourceContext(ctx.orchestrator, inboxKind)
    const controller = new AbortController()
    // Unhandled rejections terminate the DSH process, so a failure escaping the polling loop is reported as source health instead.
    const running = watch(source, controller.signal)
      .catch((error: unknown) => { source.report(SOURCE, { state: 'error', detail: String(error) }) })
    return async () => { controller.abort(); await running }
  })
}
async function watch(ctx: SourceContext, signal: AbortSignal): Promise<void> {
  let failures = 0
  await ctx.ready
  while (!signal.aborted) {
    const config = ctx.config<InboxConfig>(SOURCE)
    if (!config) {
      ctx.report(SOURCE, { state: 'paused', detail: 'Off' })
      await pause(5000, signal)
      continue
    }
    if (!config.directory || !config.replyDirectory) {
      ctx.report(SOURCE, { state: 'paused', detail: 'The inbox needs an absolute inbox directory and reply directory' })
      await pause(5000, signal)
      continue
    }
    try {
      const read = await pollRound(ctx, config, signal)
      failures = 0
      ctx.report(SOURCE, { state: 'ready', detail: read ? `${read} request${read === 1 ? '' : 's'} read; next poll ≥ ${config.pollSeconds}s` : `Watching the inbox; next poll ≥ ${config.pollSeconds}s`, at: new Date().toISOString() })
    } catch (error) {
      failures += 1
      if (failures >= config.failuresBeforeError) {
        ctx.report(SOURCE, { state: 'error', detail: `${failures} consecutive failed polls; last: ${String(error)}`, at: new Date().toISOString() })
      }
    }
    await pause(Math.max(1, config.pollSeconds) * 1000, signal)
  }
}
/** Reads every request file in order and ingests it; a file that cannot be parsed moves aside instead of blocking the inbox. */
async function pollRound(ctx: SourceContext, config: InboxConfig, signal: AbortSignal): Promise<number> {
  const directory = config.directory
  await mkdir(directory, { recursive: true })
  const entries = await readdir(directory, { withFileTypes: true })
  const names = entries.filter(entry => entry.isFile() && entry.name.toLowerCase().endsWith('.json')).map(entry => entry.name).sort()
  let read = 0
  for (const name of names) {
    if (signal.aborted || !ctx.config(SOURCE)) return read
    const path = join(directory, name)
    const stamp = await stat(path)
    let request: InboxRequest
    try {
      request = RequestSchema.parse(JSON.parse(await readFile(path, 'utf8')))
    } catch {
      await aside(directory, 'rejected', name)
      continue
    }
    const thread = request.thread ?? name.replace(/\.json$/i, '')
    const trigger: Trigger = {
      id: key('inbox-request', name), source: SOURCE, threads: [{ source: SOURCE, id: thread }],
      actor: { source: SOURCE, id: request.from }, human: true, addressed: 'direct', at: new Date(stamp.mtimeMs).toISOString(),
      text: request.text, channel: { source: SOURCE, thread, address: { directory: config.replyDirectory, thread } },
      meta: { file: name, thread, ...(request.repo ? { repo: request.repo } : {}), ...(request.branch ? { branch: request.branch } : {}) },
      ...(request.url ? { url: request.url } : {}),
    }
    await ctx.receive(trigger)
    ctx.threads.describe(`${SOURCE}:${thread}`, { label: request.text.split('\n')[0]!.slice(0, 80) })
    await aside(directory, 'processed', name)
    read += 1
  }
  return read
}
/** Moves a handled request out of the inbox so the next poll does not read it again. */
async function aside(directory: string, into: string, name: string): Promise<void> {
  const target = join(directory, into)
  await mkdir(target, { recursive: true })
  await rename(join(directory, name), join(target, `${Date.now()}-${name}`))
}