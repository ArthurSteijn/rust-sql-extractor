interface Props {
    toast: { msg: string; type: 'success' | 'error' } | null;
}

export function Toast({ toast }: Props) {
    return (
        <div className={`toast ${toast ? 'show' : ''} ${toast?.type ?? ''}`}>
            <span>{toast?.msg}</span>
        </div>
    );
}
