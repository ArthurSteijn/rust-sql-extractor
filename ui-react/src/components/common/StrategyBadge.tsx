import type { Strategy } from '../../types';
import { getStrategyDetails } from '../../utils/format';

interface Props {
    strategy: Strategy | null;
    use_hashing?: boolean;
    hasPK?: boolean;
    short?: boolean;
    className?: string;
}

export function StrategyBadge({
    strategy,
    use_hashing = false,
    hasPK = true,
    short = false,
    className = '',
}: Props) {
    const details = getStrategyDetails(strategy, use_hashing, hasPK);
    return (
        <span
            className={`strategy-badge ${details.badgeClass} ${className}`.trim()}
            title={details.label}
        >
            {short ? details.shortLabel : details.label}
        </span>
    );
}

export default StrategyBadge;
