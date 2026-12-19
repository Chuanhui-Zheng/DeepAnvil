# Record the README first-run demo (docs/demo.gif).
#
# Requires VHS, ttyd, ffmpeg, and `deepanvil` on PATH:
#
#   vhs docs/demo.tape
#
# The demo uses a throwaway DEEPANVIL_HOME and an empty ~/src/app workspace,
# unsets any real API keys, and types a placeholder key so the masked input
# and the "API key saved successfully!" step are visible. Use a revoked key
# when re-recording; never type a real secret into a recording.

Output docs/demo.gif

Require deepanvil

Set Shell "bash"
Set FontSize 18
Set Width 1100
Set Height 680
Set Padding 18
Set TypingSpeed 45ms
Set Theme "Catppuccin Mocha"
Set FontFamily "JetBrains Mono"
Set Framerate 20

Env NO_COLOR "1"

Hide
Type "export DEEPANVIL_HOME=$HOME/.deepanvil-demo && rm -rf $DEEPANVIL_HOME && unset DEEPSEEK_API_KEY DEEPANVIL_API_KEY DEEPANVIL_API_KEY && mkdir -p $HOME/src/app && cd $HOME/src/app && export PS1='$ '"
Enter
Type "clear"
Enter
Show

# 1. Launch DeepAnvil in a fresh workspace.
Type "deepanvil"
Sleep 250ms
Enter
Sleep 2.6s

# 2. Welcome dialog: select "Trust workspace" (default) and confirm.
Enter
Sleep 2.2s

# 3. Setup — Step 1: API Key. Paste a placeholder DeepSeek key (masked).
Type "sk-demo-key-replace-with-your-own"
Sleep 400ms
Enter
Sleep 2.4s

# 4. Setup Complete: press Enter to enter the main TUI and type a task.
Enter
Sleep 1.2s
Type "fix the failing auth test"
Sleep 2.4s
