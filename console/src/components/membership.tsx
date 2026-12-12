import type { Membership } from '../api/nodes'
import { Tag } from './tag'

export const MEMBERSHIPS: Membership[] = ['joining', 'active', 'fenced']

const KINDS: Record<Membership, 'plain' | 'success' | 'danger'> = {
  joining: 'plain',
  active: 'success',
  fenced: 'danger',
}

export function MembershipTag({ membership }: { membership: Membership | null }) {
  return membership === null ? <Tag kind="danger">not registered</Tag> : <Tag kind={KINDS[membership]}>{membership}</Tag>
}
