# Sourced by vev in the fish shells it starts, with the session's environment
# file as argument. At each prompt it applies the desktop and login variables
# that changed, leaving alone any the shell changed itself. Builtins only.
set -g __vev_env_file $argv[1]

# The values this shell was launched with, then the file content last applied.
set -g __vev_seen "$VEV_SHELL_ENV"
set -e -g VEV_SHELL_ENV

function __vev_hook --on-event fish_prompt
    test -r "$__vev_env_file"
    or return
    read -z -l content <$__vev_env_file 2>/dev/null
    # The x prefix keeps test from reading a value as an operator.
    test "x$content" = "x$__vev_seen"
    and return

    # The trailing '' keeps string from reading stdin when a list is empty.
    set -l last (string split -n \n -- "$__vev_seen") ''
    set -l next (string split -n \n -- "$content") ''
    for key in (string replace -r -f -- '=.*' '' $last $next)
        set -l old (string replace -r -f -- "^$key=" '' $last)
        set -l new (string replace -r -f -- "^$key=" '' $next)
        # Unchanged in the session: nothing to apply.
        test (count $old) = (count $new) -a "x$old" = "x$new"
        and continue
        # Apply only over what vev last gave.
        if set -q old[1]
            set -q $key
            and test (count $$key) = 1 -a "x$$key" = "x$old"
            or continue
        else if set -qg $key
            # A universal variable does not count: it only shows through.
            continue
        end
        if set -q new[1]
            set -gx $key $new
        else
            set -e -g $key
        end
    end
    set -g __vev_seen "$content"
end
