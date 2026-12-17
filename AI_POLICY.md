# Our stance on AI contributions

_TL;DR: **Don't use AI to write text that humans will read** - we want you to write your own pull request descriptions, issues, comments and discussion points. We want to know a human cares about the issue or question._

We respect your time, and we hope you also respect ours. AI has significantly reduced the time needed to create code, write documentation, and perform the necessary ceremony around submitting that code to an open source project like Aeron OSS. While AI tools can help us to understand submitted code, any time savings are insignificant compared to the time required to review the increased number of contributions, especially given the size, complexity, and verbosity of many of those contributions.

Whatever tools you have (or have not) used to create your code, we expect the following from you when you're interacting with the maintainers, the community, and the code in this GitHub repo:
- When raising an issue, creating a pull request, writing a comment, or engaging in a discussion, **write it yourself**. Do not use an AI/LLM to write text for other humans to read. We want to know a human understands and cares about the problem.
- You may include examples, performance numbers, data, and even useful text that came from an LLM, but it must be labeled as such, and it must not be the key body text.
- Bug reports and fixes must clearly state why they are important to an actual human.
- If English isn't your first language, you may use a translation tool on text that you wrote yourself. However, we'd much rather read imperfect English than polished LLM prose.
- This is implied from the previous points, but it's worth stating outright: don't let an agent or bot open PRs, post comments or respond to feedback on your behalf. Every issue, pull request, comment and review response must be posted by you, from your GitHub account. 

_**We may block accounts that appear to be automated or that consistently ignore these guidelines.**_

## Pull Requests

The above conditions apply to pull requests. In addition, we require the following:

- Do not add Claude (or whatever LLM/model you use) attribution in the version control commit. We want you to take full ownership of the code. Specifically, we don't want to see _Co-Authored-By: [LLM]_. 
 - State in the PR description whether an LLM helped with the change (model and version welcome).

You own the code you author for Aeron. You can write it however you like (within the constraints of licensing): hand coded in a text editor; using IDE support; working with an AI code assistant; or asking agents nicely to create it for you. But you are ultimately responsible for the code that you submit to the Aeron repo. This means that you must fully understand the code you are submitting. You must be able to explain what the code does, how it works and what the trade-offs are in the implementation. If you cannot defend your code or explain it without the use of a tool, we may reject the pull request without further discussion.

## Aeron's Maintenance is not free for us
We appreciate any effort you make to help us maintain and improve Aeron OSS. This includes making it as easy as possible for us to understand:
- What changes you want us to accept or make
- How those changes may impact us or Aeron's users going forward