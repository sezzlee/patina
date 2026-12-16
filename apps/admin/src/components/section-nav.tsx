import { Link } from '@tanstack/react-router';
import { motion, useReducedMotion } from 'motion/react';
import { useCallback, useEffect, useRef, useState } from 'react';
import { cn } from '@/lib/utils';

export type NavSection = { id: string; label: () => string };

export function SectionNav({
  label,
  sections,
}: {
  label: string;
  sections: readonly NavSection[];
}) {
  const { active, select } = useActiveSection(sections);
  const reduceMotion = useReducedMotion();

  return (
    <nav aria-label={label} className="hidden xl:block">
      <ul className="sticky top-6 flex flex-col gap-0.5 text-sm">
        {sections.map(({ id, label: sectionLabel }) => {
          const current = id === active;
          return (
            <li key={id} className="relative">
              {current ? (
                <motion.span
                  layoutId="section-nav-indicator"
                  aria-hidden
                  className="absolute inset-0 rounded-md bg-accent"
                  transition={
                    reduceMotion
                      ? { duration: 0 }
                      : { type: 'spring', stiffness: 500, damping: 40 }
                  }
                />
              ) : null}
              <Link
                to="."
                hash={id}
                hashScrollIntoView={{
                  behavior: reduceMotion ? 'auto' : 'smooth',
                  block: 'start',
                }}
                activeOptions={{ includeHash: true }}
                activeProps={{}}
                onClick={() => select(id)}
                aria-current={current ? 'location' : undefined}
                className={cn(
                  'relative block rounded-md px-2 py-1 transition-colors',
                  current
                    ? 'font-medium text-foreground'
                    : 'text-muted-foreground hover:text-foreground',
                )}
              >
                {sectionLabel()}
              </Link>
            </li>
          );
        })}
      </ul>
    </nav>
  );
}

// A section is active once its top reaches just below where a jump lands it.
// After a click the chosen section stays active until that scroll ends, so a
// short section is not overtaken by the one below it mid-animation.
const ACTIVE_LINE_PX = 120;

function useActiveSection(sections: readonly NavSection[]) {
  const [active, setActive] = useState<string | undefined>(sections[0]?.id);
  const clicked = useRef(false);

  useEffect(() => {
    // Looked up on every update: sections can mount after this effect runs.
    const update = () => {
      if (clicked.current) return;
      const elements = sections
        .map(({ id }) => document.getElementById(id))
        .filter((element): element is HTMLElement => element !== null);
      if (elements.length === 0) return;
      let current = elements[0]?.id;
      for (const element of elements) {
        if (element.getBoundingClientRect().top <= ACTIVE_LINE_PX) {
          current = element.id;
        }
      }
      const atBottom =
        window.innerHeight + window.scrollY >=
        document.documentElement.scrollHeight - 2;
      setActive(atBottom ? elements.at(-1)?.id : current);
    };
    const release = () => {
      clicked.current = false;
    };

    update();
    window.addEventListener('scroll', update, { passive: true });
    window.addEventListener('scrollend', release);
    window.addEventListener('wheel', release, { passive: true });
    window.addEventListener('touchstart', release, { passive: true });
    window.addEventListener('resize', update);
    return () => {
      window.removeEventListener('scroll', update);
      window.removeEventListener('scrollend', release);
      window.removeEventListener('wheel', release);
      window.removeEventListener('touchstart', release);
      window.removeEventListener('resize', update);
    };
  }, [sections]);

  const select = useCallback((id: string) => {
    clicked.current = true;
    setActive(id);
  }, []);

  return { active, select };
}
