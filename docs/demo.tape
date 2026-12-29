# Record the README first-run demo (docs/demo.gif).
#
# Requires VHS, ttyd, ffmpeg, and `deepanvil` on PATH:
#
#   vhs docs/demo.tape
#
# The demo uses a throwaway DEEPANVIL_HOME and an empty ~/src/app workspace,
# unsets any real API keys, and types a placeholder key so the masked input
# and the "API key saved successfully!" step are visible. The default DeepAnvil
# forge palette is recorded in color. Never type a real secret into a recording.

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

Env COLORTERM "truecolor"

Hide
Type "export DEEPANVIL_HOME=$HOME/.deepanvil-demo && rm -rf $DEEPANVIL_HOME && unset DEEPSEEK_API_KEY DEEPANVIL_API_KEY NO_COLOR && export TERM=xterm-256color COLORTERM=truecolor DEEPANVIL_COLOR=truecolor && mkdir -p $HOME/src/app && cd $HOME/src/app && export PS1='$ '"
Enter
Type "clear"
Enter
Show

# 1. Launch DeepAnvil in a fresh workspace. The welcome step draws the pixel forge.
Type "deepanvil"
Sleep 250ms
Enter
Sleep 4.2s

# 2. Workspace trust: select the default "Trust workspace" action.
Enter
Sleep 2.4s

# 3. DeepSeek setup — Step 1: API Key. Paste a placeholder key (masked input).
Type "sk-demo-key-replace-with-your-own"
Sleep 500ms
Enter
Sleep 2.6s

# 4. Setup Complete: press Enter to enter the main TUI and let the mark settle.
Enter
Sleep 4.4s
Type "fix the failing auth test"
Sleep 2.8s
