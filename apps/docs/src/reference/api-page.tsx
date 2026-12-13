import { useComponents } from 'fumadocs-openapi';
import { createOpenAPIPage } from 'fumadocs-openapi/ui';
import {
  CodeBlockTab,
  CodeBlockTabs,
  CodeBlockTabsList,
  CodeBlockTabsTrigger,
} from 'fumadocs-ui/components/codeblock';
import { createContext, use, type ComponentProps } from 'react';
import type { examples } from './examples';

type Samples = ReturnType<typeof examples>;
const SampleContext = createContext<Samples | null>(null);

function Examples() {
  const samples = use(SampleContext);
  const { CodeBlock } = useComponents();
  if (!samples) return null;
  return (
    <CodeBlockTabs defaultValue="curl" className="mt-0 mb-4 min-w-0">
      <CodeBlockTabsList>
        <CodeBlockTabsTrigger value="curl">cURL</CodeBlockTabsTrigger>
        <CodeBlockTabsTrigger value="typescript">
          TypeScript
        </CodeBlockTabsTrigger>
      </CodeBlockTabsList>
      {Object.entries(samples).map(([name, code]) => (
        <CodeBlockTab
          key={name}
          value={name}
          forceMount
          className="min-w-0 data-[state=inactive]:hidden"
        >
          <CodeBlock
            lang={name === 'curl' ? 'bash' : 'typescript'}
            code={code}
          />
        </CodeBlockTab>
      ))}
    </CodeBlockTabs>
  );
}

const OperationPage = createOpenAPIPage({
  playground: { enabled: false },
  content: { renderAPIExampleUsageTabs: () => <Examples /> },
});

export function ApiPage({
  samples,
  ...props
}: ComponentProps<typeof OperationPage> & { samples: Samples }) {
  return (
    <SampleContext value={samples}>
      <OperationPage {...props} />
    </SampleContext>
  );
}
